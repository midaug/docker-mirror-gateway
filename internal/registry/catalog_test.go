package registry

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/midaug/docker-mirror-gateway/internal/config"
)

// /v2/_catalog 补全只针对 Docker Hub 分组：Quay 等分组的仓库名首段是别名，
// 不能拿去 Hub 查。
func TestCatalogExpandsDockerHubNamespaces(t *testing.T) {
	p := newTestProxy(t, []config.UpstreamConfig{{
		Name:     "hub",
		URL:      "https://registry-1.docker.io",
		Priority: 10,
	}}, nil)
	tracker := p.Activity()
	for _, rec := range []struct{ repo, group string }{
		{"midaug/kibana", "test"},
		{"quay/nginx/nginx-ingress", "quay"},
	} {
		e := tracker.Begin("manifest", rec.repo, "latest", rec.group)
		e.Finish()
	}

	var got []string
	p.SetCatalogExpander(func(_ context.Context, hubRepos []string) []string {
		got = append([]string(nil), hubRepos...)
		// 故意带一个重复项，验证合并去重。
		return []string{"midaug/redis", "midaug/kibana"}
	})

	rec := httptest.NewRecorder()
	p.ServeCatalog(rec, httptest.NewRequest(http.MethodGet, "/v2/_catalog", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d, 响应体 = %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Repositories []string `json:"repositories"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("解析响应失败: %v", err)
	}
	if len(got) != 1 || got[0] != "midaug/kibana" {
		t.Errorf("传给补全函数的仓库 = %v, 期望只有 Docker Hub 分组的一条", got)
	}
	// catalog 仍然列出所有拉过的仓库（含 Quay），补全只追加 Hub 命名空间
	// 下的其他仓库。
	want := []string{"midaug/kibana", "midaug/redis", "quay/nginx/nginx-ingress"}
	if len(body.Repositories) != len(want) {
		t.Fatalf("目录 = %v, 期望 %v", body.Repositories, want)
	}
	for i := range want {
		if body.Repositories[i] != want[i] {
			t.Fatalf("目录 = %v, 期望 %v", body.Repositories, want)
		}
	}
}

// catalog 里没有 Docker Hub 仓库时不该触发补全，避免无意义的往返。
func TestCatalogSkipsExpansionWithoutHubRepositories(t *testing.T) {
	p := newTestProxy(t, []config.UpstreamConfig{{
		Name:     "hub",
		URL:      "https://registry-1.docker.io",
		Priority: 10,
	}}, nil)
	rec := httptest.NewRecorder()
	rec2 := httptest.NewRecorder()
	p.ServeCatalog(rec2, httptest.NewRequest(http.MethodGet, "/v2/_catalog", nil))

	called := false
	p.SetCatalogExpander(func(context.Context, []string) []string {
		called = true
		return []string{"midaug/redis"}
	})
	p.ServeCatalog(rec, httptest.NewRequest(http.MethodGet, "/v2/_catalog", nil))
	if called {
		t.Error("没有 Docker Hub 仓库时不应调用补全函数")
	}
}
