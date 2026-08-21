//go:build integration

package repository

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestAuthCacheInvalidationTriggers_CoverSecurityMutationsOnly(t *testing.T) {
	ctx := context.Background()
	suffix := time.Now().UnixNano()
	group := mustCreateGroup(t, integrationEntClient, &service.Group{
		Name: fmt.Sprintf("auth-outbox-group-%d", suffix), RateMultiplier: 1, IsExclusive: true,
	})
	user := mustCreateUser(t, integrationEntClient, &service.User{
		Email: fmt.Sprintf("auth-outbox-%d@example.com", suffix), Concurrency: 5,
	})
	groupID := group.ID
	keyValue := fmt.Sprintf("sk-auth-outbox-%d", suffix)
	apiKeyRepo := NewAPIKeyRepository(integrationEntClient, integrationDB)
	key := &service.APIKey{UserID: user.ID, GroupID: &groupID, Key: keyValue, Name: "outbox", Status: service.StatusActive}
	require.NoError(t, apiKeyRepo.Create(ctx, key))

	sum := sha256.Sum256([]byte(keyValue))
	cacheKey := hex.EncodeToString(sum[:])
	clear := func() {
		_, err := integrationDB.ExecContext(ctx, "DELETE FROM auth_cache_invalidation_outbox WHERE cache_key = $1", cacheKey)
		require.NoError(t, err)
	}
	count := func() int {
		var value int
		require.NoError(t, integrationDB.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM auth_cache_invalidation_outbox WHERE cache_key = $1", cacheKey).Scan(&value))
		return value
	}
	clear()
	t.Cleanup(clear)
	t.Cleanup(func() {
		// Keep the shared integration database isolated for suites that assert
		// platform-wide group counts. The final clear cleanup runs after this one
		// and removes invalidations emitted by these hard deletes.
		_, err := integrationDB.ExecContext(ctx, "DELETE FROM user_allowed_groups WHERE user_id = $1 OR group_id = $2", user.ID, group.ID)
		require.NoError(t, err)
		_, err = integrationDB.ExecContext(ctx, "DELETE FROM api_keys WHERE id = $1", key.ID)
		require.NoError(t, err)
		_, err = integrationDB.ExecContext(ctx, "DELETE FROM users WHERE id = $1", user.ID)
		require.NoError(t, err)
		_, err = integrationDB.ExecContext(ctx, "DELETE FROM groups WHERE id = $1", group.ID)
		require.NoError(t, err)
	})

	// SQLite 移植：触发器逻辑已上移到 repo 写方法，本测试改为通过 repo 方法触发。

	// 仅用量字段更新不应 enqueue（status/group/expires/ip 等认证字段均未变化）。
	key.QuotaUsed = 1
	require.NoError(t, apiKeyRepo.Update(ctx, key, service.APIKeyUpdateFields{QuotaUsed: true}))
	require.Zero(t, count(), "usage-only key updates must not enqueue")

	// 禁用 key 应 enqueue。
	key.Status = "disabled"
	require.NoError(t, apiKeyRepo.Update(ctx, key, service.APIKeyUpdateFields{Status: true}))
	require.Equal(t, 1, count(), "key disable must enqueue")
	clear()
	key.Status = service.StatusActive
	require.NoError(t, apiKeyRepo.Update(ctx, key, service.APIKeyUpdateFields{Status: true}))
	clear()

	userRepo := NewUserRepository(integrationEntClient, integrationDB)
	loadedUser, err := userRepo.GetByID(ctx, user.ID)
	require.NoError(t, err)
	_, err = userRepo.AdjustBalance(ctx, loadedUser.ID, 10)
	require.NoError(t, err)
	require.Zero(t, count(), "balance update with unchanged allowed groups must not enqueue")

	loadedUser.Status = "disabled"
	require.NoError(t, userRepo.Update(ctx, loadedUser, service.UserUpdateFields{Status: true}))
	require.Equal(t, 1, count(), "user disable must enqueue all active keys")
	clear()
	loadedUser.Status = service.StatusActive
	require.NoError(t, userRepo.Update(ctx, loadedUser, service.UserUpdateFields{Status: true}))
	clear()

	// 分组修饰性更新（仅名称）不应 enqueue；认证快照字段变更应 enqueue。
	groupRepo := NewGroupRepository(integrationEntClient, integrationDB)
	loadedGroup, err := groupRepo.GetByIDLite(ctx, group.ID)
	require.NoError(t, err)
	loadedGroup.Name = loadedGroup.Name + "-cosmetic"
	require.NoError(t, groupRepo.Update(ctx, loadedGroup))
	require.Zero(t, count(), "cosmetic group update must not enqueue")

	loadedGroup, err = groupRepo.GetByIDLite(ctx, group.ID)
	require.NoError(t, err)
	loadedGroup.AllowImageGeneration = !loadedGroup.AllowImageGeneration
	require.NoError(t, groupRepo.Update(ctx, loadedGroup))
	require.Equal(t, 1, count(), "image-generation permission changes must enqueue bound keys")
	clear()

	loadedGroup, err = groupRepo.GetByIDLite(ctx, group.ID)
	require.NoError(t, err)
	loadedGroup.Status = "disabled"
	require.NoError(t, groupRepo.Update(ctx, loadedGroup))
	require.Equal(t, 1, count(), "group disable must enqueue bound keys")
	clear()
	loadedGroup.Status = service.StatusActive
	require.NoError(t, groupRepo.Update(ctx, loadedGroup))
	clear()

	// 专属分组的授权/回收都应 enqueue。
	require.NoError(t, userRepo.AddGroupToAllowedGroups(ctx, user.ID, group.ID))
	require.Equal(t, 1, count(), "exclusive-group grant must enqueue")
	clear()
	require.NoError(t, userRepo.RemoveGroupFromUserAllowedGroups(ctx, user.ID, group.ID))
	require.Equal(t, 1, count(), "exclusive-group revocation must enqueue")
	clear()

	require.NoError(t, apiKeyRepo.DeleteWithAudit(ctx, key.ID))
	require.Equal(t, 1, count(), "tombstone delete must hash OLD.key exactly once")
	var stored string
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		"SELECT cache_key FROM auth_cache_invalidation_outbox WHERE cache_key = $1 LIMIT 1", cacheKey).Scan(&stored))
	require.Equal(t, cacheKey, stored)
	require.NotContains(t, stored, keyValue)
}
