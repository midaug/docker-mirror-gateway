package search

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// catalogNamespaceTTL 是命名空间仓库列表的缓存时长。客户端会反复拉
	// catalog，没必要每次都回源；十分钟足够反映新增的仓库。
	catalogNamespaceTTL = 10 * time.Minute
	// catalogNamespaceErrTTL 是失败结果的缓存时长：上游抖动时不要让每次
	// catalog 请求都白等一轮超时，但也不能把偶发失败记太久。
	catalogNamespaceErrTTL = time.Minute
	// catalogNamespaceLimit 限制单次补全的命名空间数量。catalog 里通常只有
	// 一两个用户命名空间，多取只会拖慢首屏。
	catalogNamespaceLimit = 6
	// catalogNamespaceMaxRepos 限制单个命名空间取回的仓库数。
	catalogNamespaceMaxRepos = 500
	// catalogNamespacePageSize 是 Hub 仓库列表接口的分页大小。
	catalogNamespacePageSize = 100
	// catalogNamespaceBudget 是整次补全的预算。它是 /v2/_catalog 的附加
	// 内容，慢了对客户端没有意义，超时就先返回已知仓库。
	catalogNamespaceBudget = 6 * time.Second
)

// hubRepoListURL 是「列出某个命名空间下的仓库」的接口。变量便于测试指向
// 本地假服务；正式地址与搜索接口同主机，能复用代理和账号 token。
var (
	hubRepoListURL = "https://hub.docker.com/v2/repositories/"
	// hubRepoListFallbackURL 是同一份数据的备用主机。hub.docker.com 对被
	// Cloudflare 风控的出口 IP 会返回人机校验页，registry.hub.docker.com
	// 走同一套 API、不做 JS 校验，与搜索/标签接口的兜底保持一致。
	hubRepoListFallbackURL = "https://registry.hub.docker.com/v2/repositories/"
)

// namespaceEntry 缓存一个命名空间的仓库列表。
type namespaceEntry struct {
	repos []string
	at    time.Time
	err   error
}

// ExpandCatalog 返回 catalog 中已有仓库所属命名空间在 Docker Hub 上的其他仓库。
//
// 群晖 Docker（DSM 7.1 及更早的 Docker 套件）在私有注册表里搜索时不会调用
// /v1/search，而是拉 /v2/_catalog 后在本地按关键字过滤。catalog 里只有网关
// 真正代理过的仓库，所以搜自己的命名空间时只能看到拉过的那几个。这里把
// 命名空间下的其他仓库也列出来，让这类客户端能"搜"到没拉过的镜像。
//
// repos 应当只包含 Docker Hub 分组下的仓库：其他分组（Quay、GHCR 等）的
// 仓库名首段是别名或上游命名空间，拿去 Hub 查会得到不相关的结果。
func (s *Service) ExpandCatalog(ctx context.Context, repos []string) []string {
	namespaces := catalogNamespaces(repos)
	if len(namespaces) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, catalogNamespaceBudget)
	defer cancel()
	if s.hubAuth != nil {
		// 有账号时先确保 token 可用；仓库列表与搜索共用同一份配额。
		s.hubAuth.refresh(ctx)
	}

	var (
		mu  sync.Mutex
		wg  sync.WaitGroup
		out []string
	)
	for _, ns := range namespaces {
		wg.Add(1)
		go func(ns string) {
			defer wg.Done()
			list, err := s.namespaceRepos(ctx, ns)
			if err != nil {
				// 请求被取消时不值得记日志：客户端断开或整体超时，
				// 下一次请求会重新尝试。
				if ctx.Err() == nil {
					s.log.Warn("补全 catalog 命名空间失败", "namespace", ns, "error", err)
				}
				return
			}
			mu.Lock()
			out = append(out, list...)
			mu.Unlock()
		}(ns)
	}
	wg.Wait()

	sort.Strings(out)
	return dedupeSorted(out)
}

// catalogNamespaces 从仓库名里提取命名空间，跳过官方镜像（library/）与
// 单段仓库名，返回去重后的有序列表。
func catalogNamespaces(repos []string) []string {
	seen := make(map[string]bool)
	for _, repo := range repos {
		i := strings.IndexByte(repo, '/')
		if i <= 0 {
			continue
		}
		ns := repo[:i]
		if strings.EqualFold(ns, "library") || seen[ns] {
			continue
		}
		seen[ns] = true
		if len(seen) >= catalogNamespaceLimit {
			break
		}
	}
	out := make([]string, 0, len(seen))
	for ns := range seen {
		out = append(out, ns)
	}
	sort.Strings(out)
	return out
}

// namespaceRepos 返回命名空间下的仓库名，带成功/失败缓存。
func (s *Service) namespaceRepos(ctx context.Context, namespace string) ([]string, error) {
	s.nsMu.Lock()
	if e, ok := s.nsCache[namespace]; ok {
		ttl := catalogNamespaceTTL
		if e.err != nil {
			ttl = catalogNamespaceErrTTL
		}
		if time.Since(e.at) < ttl {
			s.nsMu.Unlock()
			return e.repos, e.err
		}
	}
	s.nsMu.Unlock()

	repos, err := s.fetchNamespaceRepos(ctx, namespace)
	if ctx.Err() == nil {
		s.cacheNamespace(namespace, namespaceEntry{repos: repos, at: time.Now(), err: err})
	}
	return repos, err
}

// cacheNamespace 写入命名空间缓存，顺带清理过期项，避免长期累积。
func (s *Service) cacheNamespace(namespace string, entry namespaceEntry) {
	s.nsMu.Lock()
	defer s.nsMu.Unlock()
	if len(s.nsCache) >= 32 {
		for ns, e := range s.nsCache {
			ttl := catalogNamespaceTTL
			if e.err != nil {
				ttl = catalogNamespaceErrTTL
			}
			if time.Since(e.at) >= ttl {
				delete(s.nsCache, ns)
			}
		}
	}
	s.nsCache[namespace] = entry
}

// fetchNamespaceRepos 分页拉取命名空间下的仓库，最多 catalogNamespaceMaxRepos 个。
//
// 主接口被 Cloudflare 拦截时换备用主机重试：与搜索、标签补查走同一套兜底，
// 否则出口 IP 被风控时 catalog 补全会静默失效。
func (s *Service) fetchNamespaceRepos(ctx context.Context, namespace string) ([]string, error) {
	repos, err := s.fetchNamespaceReposFrom(ctx, hubRepoListURL, namespace)
	if err == nil || !shouldTryFallback(err) {
		return repos, err
	}
	fallback, fbErr := s.fetchNamespaceReposFrom(ctx, hubRepoListFallbackURL, namespace)
	if fbErr != nil {
		return repos, fmt.Errorf("仓库列表主接口不可用（%v）；备用主机也失败: %w", err, fbErr)
	}
	s.catalogFallbackOnce.Do(func() {
		s.log.Warn("Docker Hub 仓库列表被拦截，已自动改用备用主机", "reason", err)
	})
	return fallback, nil
}

// fetchNamespaceReposFrom 从指定主机分页拉取命名空间下的仓库。
func (s *Service) fetchNamespaceReposFrom(ctx context.Context, base, namespace string) ([]string, error) {
	current := fmt.Sprintf("%s%s/?page_size=%d", base, url.PathEscape(namespace), catalogNamespacePageSize)
	client := s.hubHTTPClient()
	repos := make([]string, 0, catalogNamespacePageSize)
	for current != "" && len(repos) < catalogNamespaceMaxRepos {
		// 复用 fetchWith：状态码、Cloudflare 人机校验（含 200 HTML）与
		// 响应体大小限制都和搜索接口保持一致。
		data, err := s.fetchWith(ctx, client, current, "application/json")
		if err != nil {
			return repos, err
		}
		var payload struct {
			Next    string `json:"next"`
			Results []struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"results"`
		}
		if err := json.Unmarshal(data, &payload); err != nil {
			return repos, fmt.Errorf("解析 Docker Hub 仓库列表失败: %w", err)
		}
		for _, r := range payload.Results {
			name := strings.TrimSpace(r.Name)
			if name == "" {
				continue
			}
			ns := strings.TrimSpace(r.Namespace)
			if ns == "" {
				ns = namespace
			}
			repos = append(repos, ns+"/"+name)
		}
		current = resolveNextURL(current, payload.Next)
	}
	if len(repos) > catalogNamespaceMaxRepos {
		repos = repos[:catalogNamespaceMaxRepos]
	}
	return repos, nil
}

// resolveNextURL 把分页响应里的 next 解析成绝对地址；空串表示没有下一页。
func resolveNextURL(base, next string) string {
	next = strings.TrimSpace(next)
	if next == "" {
		return ""
	}
	b, err := url.Parse(base)
	if err != nil {
		return ""
	}
	r, err := url.Parse(next)
	if err != nil {
		return ""
	}
	resolved := b.ResolveReference(r)
	// 只跟随同主机的下一页：分页地址由上游给出，不该把请求带到别处。
	if resolved.Host != b.Host {
		return ""
	}
	return resolved.String()
}

// dedupeSorted 去掉已排序切片里的重复项。
func dedupeSorted(in []string) []string {
	if len(in) < 2 {
		return in
	}
	out := in[:1]
	for _, v := range in[1:] {
		if v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}
