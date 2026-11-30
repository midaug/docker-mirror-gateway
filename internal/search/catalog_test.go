package search

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// 只有 Docker Hub 的用户命名空间需要补全：官方镜像（library/）太多，
// 单段仓库名不是命名空间。
func TestCatalogNamespaces(t *testing.T) {
	got := catalogNamespaces([]string{
		"library/nginx",
		"nginx",
		"midaug/kibana",
		"midaug/redis",
		"openshifttest/nginx-alpine",
	})
	want := []string{"midaug", "openshifttest"}
	if len(got) != len(want) {
		t.Fatalf("命名空间 = %v, 期望 %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("命名空间 = %v, 期望 %v", got, want)
		}
	}
}

func TestExpandCatalogListsNamespaceRepositories(t *testing.T) {
	var gotPath, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotQuery = r.URL.Path, r.URL.RawQuery
		if r.URL.Path != "/v2/repositories/midaug/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"next":"","results":[` +
			`{"name":"kibana","namespace":"midaug"},` +
			`{"name":"redis","namespace":"midaug"}]}`))
	}))
	defer srv.Close()
	old := hubRepoListURL
	hubRepoListURL = srv.URL + "/v2/repositories/"
	defer func() { hubRepoListURL = old }()

	svc := New(srv.Client(), time.Second, []string{"hub"}, false, nil)
	got := svc.ExpandCatalog(context.Background(), []string{"midaug/kibana", "library/nginx", "solo"})

	want := []string{"midaug/kibana", "midaug/redis"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("补全结果 = %v, 期望 %v", got, want)
	}
	if gotPath != "/v2/repositories/midaug/" {
		t.Errorf("请求路径 = %q", gotPath)
	}
	if gotQuery != "page_size=100" {
		t.Errorf("查询参数 = %q", gotQuery)
	}
}

// 分页的 next 可能是绝对地址，也可能是相对地址；两种都要跟完。
func TestExpandCatalogFollowsPagination(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("page") == "2" {
			_, _ = w.Write([]byte(`{"next":"","results":[{"name":"redis","namespace":"midaug"}]}`))
			return
		}
		next := "http://" + r.Host + "/v2/repositories/midaug/?page=2"
		_, _ = w.Write([]byte(`{"next":"` + next + `","results":[{"name":"kibana","namespace":"midaug"}]}`))
	}))
	defer srv.Close()
	old := hubRepoListURL
	hubRepoListURL = srv.URL + "/v2/repositories/"
	defer func() { hubRepoListURL = old }()

	svc := New(srv.Client(), time.Second, []string{"hub"}, false, nil)
	got := svc.ExpandCatalog(context.Background(), []string{"midaug/kibana"})
	want := []string{"midaug/kibana", "midaug/redis"}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("补全结果 = %v, 期望 %v", got, want)
	}
}

// catalog 会被反复拉取，成功结果必须缓存，不能每次都回源。
func TestExpandCatalogCachesResults(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"next":"","results":[{"name":"kibana","namespace":"midaug"}]}`))
	}))
	defer srv.Close()
	old := hubRepoListURL
	hubRepoListURL = srv.URL + "/v2/repositories/"
	defer func() { hubRepoListURL = old }()

	svc := New(srv.Client(), time.Second, []string{"hub"}, false, nil)
	for i := 0; i < 3; i++ {
		if got := svc.ExpandCatalog(context.Background(), []string{"midaug/kibana"}); len(got) != 1 {
			t.Fatalf("第 %d 次补全结果 = %v", i+1, got)
		}
	}
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Errorf("上游请求次数 = %d, 期望 1（命中缓存）", n)
	}
}

// /v2/_catalog 补全与搜索共用同一套兜底：主接口被 Cloudflare 拦截时，
// 换 registry.hub.docker.com 拉同一份列表，否则出口 IP 被风控时补全静默失效。
func TestExpandCatalogFallsBackOnCloudflareChallenge(t *testing.T) {
	var fallbackCalls int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("<html><head><title>Just a moment...</title></head></html>"))
	}))
	defer primary.Close()
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&fallbackCalls, 1)
		if r.URL.Path != "/v2/repositories/midaug/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"next":"","results":[
			{"name":"redis","namespace":"midaug"}]}`))
	}))
	defer fallback.Close()

	oldPrimary, oldFallback := hubRepoListURL, hubRepoListFallbackURL
	hubRepoListURL = primary.URL + "/v2/repositories/"
	hubRepoListFallbackURL = fallback.URL + "/v2/repositories/"
	defer func() {
		hubRepoListURL, hubRepoListFallbackURL = oldPrimary, oldFallback
	}()

	svc := New(fallback.Client(), time.Second, []string{"hub"}, false, nil)
	got := svc.ExpandCatalog(context.Background(), []string{"midaug/kibana"})
	if len(got) != 1 || got[0] != "midaug/redis" {
		t.Fatalf("补全结果 = %v, 期望走备用主机拿到 midaug/redis", got)
	}
	if n := atomic.LoadInt32(&fallbackCalls); n != 1 {
		t.Errorf("备用主机请求次数 = %d, 期望 1", n)
	}
}

// 非兜底类错误（如 401）不该换主机重试，避免把凭据问题重复打两遍。
func TestExpandCatalogNoFallbackOnUnauthorized(t *testing.T) {
	var fallbackCalls int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer primary.Close()
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&fallbackCalls, 1)
		_, _ = w.Write([]byte(`{"results":[]}`))
	}))
	defer fallback.Close()

	oldPrimary, oldFallback := hubRepoListURL, hubRepoListFallbackURL
	hubRepoListURL = primary.URL + "/v2/repositories/"
	hubRepoListFallbackURL = fallback.URL + "/v2/repositories/"
	defer func() {
		hubRepoListURL, hubRepoListFallbackURL = oldPrimary, oldFallback
	}()

	svc := New(fallback.Client(), time.Second, []string{"hub"}, false, nil)
	if got := svc.ExpandCatalog(context.Background(), []string{"midaug/kibana"}); len(got) != 0 {
		t.Fatalf("补全结果 = %v, 期望空", got)
	}
	if n := atomic.LoadInt32(&fallbackCalls); n != 0 {
		t.Errorf("401 不应触发备用主机，实际请求 %d 次", n)
	}
}

// 上游失败时不能让 catalog 卡住：失败结果短暂缓存，且补全返回空集。
func TestExpandCatalogFailureIsCached(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()
	old, oldFallback := hubRepoListURL, hubRepoListFallbackURL
	hubRepoListURL = srv.URL + "/v2/repositories/"
	hubRepoListFallbackURL = srv.URL + "/v2/repositories/"
	defer func() { hubRepoListURL, hubRepoListFallbackURL = old, oldFallback }()

	svc := New(srv.Client(), time.Second, []string{"hub"}, false, nil)
	for i := 0; i < 2; i++ {
		if got := svc.ExpandCatalog(context.Background(), []string{"midaug/kibana"}); len(got) != 0 {
			t.Fatalf("第 %d 次补全结果 = %v, 期望空", i+1, got)
		}
	}
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Errorf("上游请求次数 = %d, 期望 1（失败也缓存）", n)
	}
}
