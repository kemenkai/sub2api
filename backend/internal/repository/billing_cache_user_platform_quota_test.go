//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

func newMemoryBillingCache(t *testing.T) service.BillingCache {
	t.Helper()
	return NewBillingCache(NewMemoryStore())
}

func TestUserPlatformQuotaCache_GetMissReturnsNotFound(t *testing.T) {
	c := newMemoryBillingCache(t)
	entry, ok, err := c.GetUserPlatformQuotaCache(context.Background(), 1, "anthropic")
	if err != nil {
		t.Fatal(err)
	}
	if ok || entry != nil {
		t.Errorf("expected miss, got ok=%v entry=%v", ok, entry)
	}
}

func TestUserPlatformQuotaCache_SetThenGet(t *testing.T) {
	c := newMemoryBillingCache(t)
	ctx := context.Background()
	dailyLimit := 20.0
	ts := time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC)
	in := &service.UserPlatformQuotaCacheEntry{
		DailyUsageUSD:    1.5,
		WeeklyUsageUSD:   3.0,
		MonthlyUsageUSD:  10.0,
		Version:          7,
		SchemaVersion:    service.UserPlatformQuotaCacheSchemaV1,
		DailyLimitUSD:    &dailyLimit,
		DailyWindowStart: &ts,
	}
	if err := c.SetUserPlatformQuotaCache(ctx, 1, "openai", in, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, ok, err := c.GetUserPlatformQuotaCache(ctx, 1, "openai")
	if err != nil || !ok {
		t.Fatalf("get: ok=%v err=%v", ok, err)
	}
	if got.DailyUsageUSD != 1.5 || got.WeeklyUsageUSD != 3.0 || got.MonthlyUsageUSD != 10.0 || got.Version != 7 {
		t.Errorf("got = %+v, want %+v", got, in)
	}
	if got.SchemaVersion != service.UserPlatformQuotaCacheSchemaV1 {
		t.Errorf("SchemaVersion = %d, want %d", got.SchemaVersion, service.UserPlatformQuotaCacheSchemaV1)
	}
	if got.DailyLimitUSD == nil || *got.DailyLimitUSD != dailyLimit {
		t.Errorf("DailyLimitUSD = %v, want %v", got.DailyLimitUSD, dailyLimit)
	}
	if got.DailyWindowStart == nil || !got.DailyWindowStart.Equal(ts) {
		t.Errorf("DailyWindowStart = %v, want %v", got.DailyWindowStart, ts)
	}
}

func TestUserPlatformQuotaCache_NilLimitSetThenGet(t *testing.T) {
	c := newMemoryBillingCache(t)
	ctx := context.Background()
	in := &service.UserPlatformQuotaCacheEntry{
		DailyUsageUSD: 1.0,
		SchemaVersion: service.UserPlatformQuotaCacheSchemaV1,
		// DailyLimitUSD nil → 无限额
	}
	if err := c.SetUserPlatformQuotaCache(ctx, 1, "openai", in, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, ok, err := c.GetUserPlatformQuotaCache(ctx, 1, "openai")
	if err != nil || !ok {
		t.Fatalf("get: ok=%v err=%v", ok, err)
	}
	if got.DailyLimitUSD != nil {
		t.Errorf("DailyLimitUSD should be nil for unlimited, got %v", got.DailyLimitUSD)
	}
}

func TestUserPlatformQuotaCache_IncrMissIsNoop(t *testing.T) {
	c := newMemoryBillingCache(t)
	if err := c.IncrUserPlatformQuotaUsageCache(context.Background(), 1, "openai", 0.5, time.Minute, false); err != nil {
		t.Fatal(err)
	}
	_, ok, _ := c.GetUserPlatformQuotaCache(context.Background(), 1, "openai")
	if ok {
		t.Error("expected key absent after no-op incr")
	}
}

func TestUserPlatformQuotaCache_IncrHitAccumulates(t *testing.T) {
	c := newMemoryBillingCache(t)
	ctx := context.Background()
	// SchemaVersion 必须显式设为 V1，否则守卫会因 schema 不匹配而跳过累加。
	_ = c.SetUserPlatformQuotaCache(ctx, 1, "openai", &service.UserPlatformQuotaCacheEntry{
		Version:       1,
		SchemaVersion: service.UserPlatformQuotaCacheSchemaV1,
	}, time.Minute)
	if err := c.IncrUserPlatformQuotaUsageCache(ctx, 1, "openai", 0.5, time.Minute, false); err != nil {
		t.Fatal(err)
	}
	if err := c.IncrUserPlatformQuotaUsageCache(ctx, 1, "openai", 0.25, time.Minute, false); err != nil {
		t.Fatal(err)
	}
	got, _, _ := c.GetUserPlatformQuotaCache(ctx, 1, "openai")
	if got.DailyUsageUSD != 0.75 || got.WeeklyUsageUSD != 0.75 || got.MonthlyUsageUSD != 0.75 {
		t.Errorf("got %+v, want daily/weekly/monthly=0.75", got)
	}
	if got.Version != 3 {
		t.Errorf("version = %d, want 3 (initial 1 + 2 incr)", got.Version)
	}
}

func TestUserPlatformQuotaCache_IncrSkipsLegacySchemaAndDoesNotMarkDirty(t *testing.T) {
	c := newMemoryBillingCache(t)
	ctx := context.Background()
	// 旧版 entry（缺 schema_version，解析为 0）不参与累加，也不得进入脏集。
	_ = c.SetUserPlatformQuotaCache(ctx, 2, "openai", &service.UserPlatformQuotaCacheEntry{
		Version:      1,
		DailyUsageUSD: 5,
	}, time.Minute)
	if err := c.IncrUserPlatformQuotaUsageCache(ctx, 2, "openai", 0.5, time.Minute, true); err != nil {
		t.Fatal(err)
	}
	got, ok, _ := c.GetUserPlatformQuotaCache(ctx, 2, "openai")
	if !ok || got.DailyUsageUSD != 5 || got.Version != 1 {
		t.Errorf("legacy entry must stay untouched, got %+v ok=%v", got, ok)
	}
	dirty, err := c.PopDirtyUserPlatformQuotaKeys(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dirty) != 0 {
		t.Errorf("legacy entry must not be marked dirty, got %v", dirty)
	}
}

func TestUserPlatformQuotaCache_DirtySetPopAndReadd(t *testing.T) {
	c := newMemoryBillingCache(t)
	ctx := context.Background()
	_ = c.SetUserPlatformQuotaCache(ctx, 3, "openai", &service.UserPlatformQuotaCacheEntry{
		SchemaVersion: service.UserPlatformQuotaCacheSchemaV1,
	}, time.Minute)
	if err := c.IncrUserPlatformQuotaUsageCache(ctx, 3, "openai", 1, time.Minute, true); err != nil {
		t.Fatal(err)
	}

	dirty, err := c.PopDirtyUserPlatformQuotaKeys(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dirty) != 1 || dirty[0].UserID != 3 || dirty[0].Platform != "openai" {
		t.Fatalf("dirty pop = %v", dirty)
	}
	// 弹出后脏集为空
	dirty, err = c.PopDirtyUserPlatformQuotaKeys(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dirty) != 0 {
		t.Errorf("expected empty dirty set after pop, got %v", dirty)
	}

	// flush 失败回填后可再次弹出
	if err := c.ReaddDirtyUserPlatformQuotaKeys(ctx, []service.UserPlatformQuotaKey{{UserID: 3, Platform: "openai"}}); err != nil {
		t.Fatal(err)
	}
	dirty, err = c.PopDirtyUserPlatformQuotaKeys(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dirty) != 1 || dirty[0].UserID != 3 {
		t.Fatalf("readd pop = %v", dirty)
	}

	// 空切片回填是 no-op
	if err := c.ReaddDirtyUserPlatformQuotaKeys(ctx, nil); err != nil {
		t.Fatal(err)
	}
}

func TestUserPlatformQuotaCache_BatchGet(t *testing.T) {
	c := newMemoryBillingCache(t)
	ctx := context.Background()
	_ = c.SetUserPlatformQuotaCache(ctx, 4, "openai", &service.UserPlatformQuotaCacheEntry{
		DailyUsageUSD: 2,
		SchemaVersion: service.UserPlatformQuotaCacheSchemaV1,
	}, time.Minute)

	got, err := c.BatchGetUserPlatformQuotaCache(ctx, []service.UserPlatformQuotaKey{
		{UserID: 4, Platform: "openai"},
		{UserID: 4, Platform: "gemini"}, // MISS
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2", len(got))
	}
	if got[0] == nil || got[0].DailyUsageUSD != 2 {
		t.Errorf("got[0] = %+v", got[0])
	}
	if got[1] != nil {
		t.Errorf("got[1] should be nil for miss, got %+v", got[1])
	}
}

func TestUserPlatformQuotaCache_Delete(t *testing.T) {
	c := newMemoryBillingCache(t)
	ctx := context.Background()
	_ = c.SetUserPlatformQuotaCache(ctx, 1, "openai", &service.UserPlatformQuotaCacheEntry{Version: 1}, time.Minute)
	if err := c.DeleteUserPlatformQuotaCache(ctx, 1, "openai"); err != nil {
		t.Fatal(err)
	}
	_, ok, _ := c.GetUserPlatformQuotaCache(ctx, 1, "openai")
	if ok {
		t.Error("expected miss after delete")
	}
}
