/*
 * web_crawler.go
 * 並列Webクローラー・リンク解析システム
 * 
 * 【処理概要】
 * Webページを並列クロールし、リンク構造を解析・可視化するツール
 * 
 * 【主な機能】
 * - 並列処理による高速クローリング（goroutine）
 * - URLの正規化と重複チェック
 * - リンク階層の解析
 * - クロール結果の統計情報生成
 * - JSON形式でのデータエクスポート
 * 
 * 【使用技術】
 * goroutine、channel、sync、構造体、インターフェース、エラーハンドリング
 * 
 * 【実行方法】
 * go run web_crawler.go
 */

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

// MARK: - カスタムエラー型
// クローリング中に発生するエラー
type CrawlError struct {
	URL     string
	Message string
}

func (e *CrawlError) Error() string {
	return fmt.Sprintf("Crawl error at %s: %s", e.URL, e.Message)
}

// MARK: - ページ情報構造体
// クロールした個別ページの情報を保持
type PageInfo struct {
	URL         string    `json:"url"`
	Title       string    `json:"title"`
	Links       []string  `json:"links"`
	Depth       int       `json:"depth"`
	StatusCode  int       `json:"status_code"`
	ContentSize int       `json:"content_size"`
	CrawledAt   time.Time `json:"crawled_at"`
}

// MARK: - クローラー設定構造体
type CrawlerConfig struct {
	MaxDepth       int           // 最大クロール深度
	MaxPages       int           // 最大ページ数
	MaxConcurrent  int           // 最大並列数
	Timeout        time.Duration // HTTPタイムアウト
	RateLimitDelay time.Duration // リクエスト間隔
	UserAgent      string        // User-Agentヘッダー
}

// デフォルト設定を返す
func DefaultConfig() CrawlerConfig {
	return CrawlerConfig{
		MaxDepth:       2,
		MaxPages:       50,
		MaxConcurrent:  5,
		Timeout:        10 * time.Second,
		RateLimitDelay: 500 * time.Millisecond,
		UserAgent:      "GoWebCrawler/1.0",
	}
}

// MARK: - クローラーメイン構造体
// Webクローリングの主要ロジックを実装
type Crawler struct {
	config   CrawlerConfig
	visited  map[string]bool       // 訪問済みURLを記録
	pages    map[string]*PageInfo  // クロール結果を保存
	mu       sync.Mutex            // マップへの並列アクセスを保護
	wg       sync.WaitGroup        // goroutineの完了を待機
	semaphore chan struct{}        // 並列数を制限
	client   *http.Client          // HTTPクライアント
}

// 新しいクローラーを作成
func NewCrawler(config CrawlerConfig) *Crawler {
	return &Crawler{
		config:    config,
		visited:   make(map[string]bool),
		pages:     make(map[string]*PageInfo),
		semaphore: make(chan struct{}, config.MaxConcurrent),
		client: &http.Client{
			Timeout: config.Timeout,
		},
	}
}

// URLを正規化（末尾のスラッシュ削除、フラグメント削除など）
func (c *Crawler) normalizeURL(rawURL string) (string, error) {
	// URLをパース
	parsedURL, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	
	// フラグメント（#以降）を削除
	parsedURL.Fragment = ""
	
	// 末尾のスラッシュを削除
	parsedURL.Path = strings.TrimSuffix(parsedURL.Path, "/")
	
	return parsedURL.String(), nil
}

// URLが既に訪問済みかチェック
func (c *Crawler) isVisited(url string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.visited[url]
}

// URLを訪問済みとしてマーク
func (c *Crawler) markVisited(url string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.visited[url] = true
}

// クロール結果を保存
func (c *Crawler) savePage(page *PageInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pages[page.URL] = page
}

// 現在のページ数を取得
func (c *Crawler) pageCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pages)
}

// HTMLからリンクを抽出（簡易版パーサー）
func (c *Crawler) extractLinks(html string, baseURL string) []string {
	var links []string
	
	// <a href="..."> タグを正規表現で抽出
	re := regexp.MustCompile(`<a\s+[^>]*href=["']([^"']+)["']`)
	matches := re.FindAllStringSubmatch(html, -1)
	
	// ベースURLをパース
	base, err := url.Parse(baseURL)
	if err != nil {
		return links
	}
	
	// 各リンクを処理
	for _, match := range matches {
		if len(match) < 2 {
			continue
		}
		
		link := match[1]
		
		// 相対URLを絶対URLに変換
		absoluteURL, err := base.Parse(link)
		if err != nil {
			continue
		}
		
		// 同じドメインのリンクのみを収集
		if absoluteURL.Host == base.Host && absoluteURL.Scheme == "http" || absoluteURL.Scheme == "https" {
			normalized, err := c.normalizeURL(absoluteURL.String())
			if err == nil {
				links = append(links, normalized)
			}
		}
	}
	
	return links
}

// HTMLからタイトルを抽出（簡易版）
func (c *Crawler) extractTitle(html string) string {
	re := regexp.MustCompile(`<title[^>]*>([^<]+)</title>`)
	matches := re.FindStringSubmatch(html)
	if len(matches) >= 2 {
		return strings.TrimSpace(matches[1])
	}
	return ""
}

// 単一ページをクロール
func (c *Crawler) crawlPage(targetURL string, depth int) error {
	// セマフォで並列数を制限（チャネルに送信、処理後に受信）
	c.semaphore <- struct{}{}
	defer func() { <-c.semaphore }()
	
	// レート制限のための待機
	time.Sleep(c.config.RateLimitDelay)
	
	// HTTPリクエストを作成
	req, err := http.NewRequest("GET", targetURL, nil)
	if err != nil {
		return &CrawlError{URL: targetURL, Message: err.Error()}
	}
	
	// User-Agentヘッダーを設定
	req.Header.Set("User-Agent", c.config.UserAgent)
	
	// リクエストを送信
	fmt.Printf("🔍 クロール中: %s (深度: %d)\n", targetURL, depth)
	resp, err := c.client.Do(req)
	if err != nil {
		return &CrawlError{URL: targetURL, Message: err.Error()}
	}
	defer resp.Body.Close()
	
	// レスポンスボディを読み込み
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return &CrawlError{URL: targetURL, Message: err.Error()}
	}
	
	html := string(body)
	
	// タイトルを抽出
	title := c.extractTitle(html)
	
	// リンクを抽出
	links := c.extractLinks(html, targetURL)
	
	// ページ情報を作成
	page := &PageInfo{
		URL:         targetURL,
		Title:       title,
		Links:       links,
		Depth:       depth,
		StatusCode:  resp.StatusCode,
		ContentSize: len(body),
		CrawledAt:   time.Now(),
	}
	
	// 結果を保存
	c.savePage(page)
	
	return nil
}

// クロールを開始（並列処理）
func (c *Crawler) Crawl(startURL string) error {
	// 開始URLを正規化
	normalizedURL, err := c.normalizeURL(startURL)
	if err != nil {
		return fmt.Errorf("invalid start URL: %w", err)
	}
	
	// クロールを開始
	c.wg.Add(1)
	go c.crawlRecursive(normalizedURL, 0)
	
	// 全てのgoroutineが完了するまで待機
	c.wg.Wait()
	
	return nil
}

// 再帰的にクロール（goroutineで並列実行）
func (c *Crawler) crawlRecursive(targetURL string, depth int) {
	defer c.wg.Done()
	
	// 最大深度チェック
	if depth > c.config.MaxDepth {
		return
	}
	
	// 最大ページ数チェック
	if c.pageCount() >= c.config.MaxPages {
		return
	}
	
	// 訪問済みチェック
	if c.isVisited(targetURL) {
		return
	}
	
	// 訪問済みとしてマーク
	c.markVisited(targetURL)
	
	// ページをクロール
	err := c.crawlPage(targetURL, depth)
	if err != nil {
		fmt.Printf("⚠️  エラー: %v\n", err)
		return
	}
	
	// クロールしたページからリンクを取得
	c.mu.Lock()
	page, exists := c.pages[targetURL]
	c.mu.Unlock()
	
	if !exists {
		return
	}
	
	// 子リンクを並列にクロール
	for _, link := range page.Links {
		// 最大ページ数に達したら停止
		if c.pageCount() >= c.config.MaxPages {
			break
		}
		
		// 未訪問のリンクのみクロール
		if !c.isVisited(link) {
			c.wg.Add(1)
			go c.crawlRecursive(link, depth+1)
		}
	}
}

// MARK: - 統計情報構造体
type CrawlStats struct {
	TotalPages      int               `json:"total_pages"`
	TotalLinks      int               `json:"total_links"`
	AverageLinks    float64           `json:"average_links"`
	MaxDepth        int               `json:"max_depth"`
	PagesByDepth    map[int]int       `json:"pages_by_depth"`
	StatusCodes     map[int]int       `json:"status_codes"`
	TotalSize       int               `json:"total_size_bytes"`
	CrawlDuration   string            `json:"crawl_duration"`
}

// 統計情報を計算
func (c *Crawler) GetStatistics(duration time.Duration) CrawlStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	stats := CrawlStats{
		TotalPages:   len(c.pages),
		PagesByDepth: make(map[int]int),
		StatusCodes:  make(map[int]int),
	}
	
	// 各ページを集計
	for _, page := range c.pages {
		// リンク数を加算
		stats.TotalLinks += len(page.Links)
		
		// 深度別ページ数をカウント
		stats.PagesByDepth[page.Depth]++
		
		// 最大深度を更新
		if page.Depth > stats.MaxDepth {
			stats.MaxDepth = page.Depth
		}
		
		// ステータスコード別にカウント
		stats.StatusCodes[page.StatusCode]++
		
		// 総サイズを加算
		stats.TotalSize += page.ContentSize
	}
	
	// 平均リンク数を計算
	if stats.TotalPages > 0 {
		stats.AverageLinks = float64(stats.TotalLinks) / float64(stats.TotalPages)
	}
	
	// クロール時間を設定
	stats.CrawlDuration = duration.String()
	
	return stats
}

// 結果をJSON形式でエクスポート
func (c *Crawler) ExportJSON(filename string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	// JSON形式に変換
	data, err := json.MarshalIndent(c.pages, "", "  ")
	if err != nil {
		return err
	}
	
	// ファイルに書き込み
	err = os.WriteFile(filename, data, 0644)
	if err != nil {
		return err
	}
	
	fmt.Printf("💾 結果を保存: %s\n", filename)
	return nil
}

// 統計情報を表示
func (c *Crawler) PrintStatistics(stats CrawlStats) {
	fmt.Println("\n" + strings.Repeat("=", 70))
	fmt.Println("📊 クロール統計")
	fmt.Println(strings.Repeat("=", 70))
	
	fmt.Printf("\n【基本情報】\n")
	fmt.Printf("  総ページ数:       %d\n", stats.TotalPages)
	fmt.Printf("  総リンク数:       %d\n", stats.TotalLinks)
	fmt.Printf("  平均リンク数:     %.2f\n", stats.AverageLinks)
	fmt.Printf("  最大深度:         %d\n", stats.MaxDepth)
	fmt.Printf("  総データサイズ:   %.2f MB\n", float64(stats.TotalSize)/(1024*1024))
	fmt.Printf("  クロール時間:     %s\n", stats.CrawlDuration)
	
	fmt.Printf("\n【深度別ページ数】\n")
	for depth := 0; depth <= stats.MaxDepth; depth++ {
		count := stats.PagesByDepth[depth]
		fmt.Printf("  深度 %d: %d ページ\n", depth, count)
	}
	
	fmt.Printf("\n【HTTPステータスコード】\n")
	for code, count := range stats.StatusCodes {
		fmt.Printf("  %d: %d ページ\n", code, count)
	}
	
	fmt.Println(strings.Repeat("=", 70))
}

// MARK: - サンプルHTML生成
// テスト用のサンプルHTMLサーバーを起動
func startSampleServer() {
	// サンプルページを定義
	pages := map[string]string{
		"/": `
			<html><head><title>ホームページ</title></head><body>
			<h1>サンプルサイト</h1>
			<a href="/page1">ページ1へ</a>
			<a href="/page2">ページ2へ</a>
			<a href="/about">Aboutへ</a>
			</body></html>
		`,
		"/page1": `
			<html><head><title>ページ1</title></head><body>
			<h1>ページ1</h1>
			<a href="/">ホームへ</a>
			<a href="/page1-1">ページ1-1へ</a>
			<a href="/page1-2">ページ1-2へ</a>
			</body></html>
		`,
		"/page2": `
			<html><head><title>ページ2</title></head><body>
			<h1>ページ2</h1>
			<a href="/">ホームへ</a>
			<a href="/page2-1">ページ2-1へ</a>
			</body></html>
		`,
		"/page1-1": `
			<html><head><title>ページ1-1</title></head><body>
			<h1>ページ1-1</h1>
			<a href="/page1">戻る</a>
			</body></html>
		`,
		"/page1-2": `
			<html><head><title>ページ1-2</title></head><body>
			<h1>ページ1-2</h1>
			<a href="/page1">戻る</a>
			</body></html>
		`,
		"/page2-1": `
			<html><head><title>ページ2-1</title></head><body>
			<h1>ページ2-1</h1>
			<a href="/page2">戻る</a>
			</body></html>
		`,
		"/about": `
			<html><head><title>About</title></head><body>
			<h1>About</h1>
			<p>これはサンプルサイトです</p>
			<a href="/">ホームへ</a>
			</body></html>
		`,
	}
	
	// HTTPハンドラを設定
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// パスに対応するHTMLを返す
		if html, exists := pages[r.URL.Path]; exists {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprint(w, html)
		} else {
			http.NotFound(w, r)
		}
	})
	
	// サーバーを別goroutineで起動
	go func() {
		fmt.Println("🌐 サンプルサーバーを起動: http://localhost:8080")
		if err := http.ListenAndServe(":8080", nil); err != nil {
			fmt.Printf("サーバーエラー: %v\n", err)
		}
	}()
	
	// サーバーが起動するまで少し待機
	time.Sleep(500 * time.Millisecond)
}

// MARK: - メイン実行部分
func main() {
	fmt.Println("🚀 Webクローラー起動\n")
	
	// サンプルサーバーを起動
	startSampleServer()
	
	// クローラー設定
	config := DefaultConfig()
	config.MaxDepth = 2
	config.MaxPages = 20
	config.MaxConcurrent = 3
	
	// クローラーを作成
	crawler := NewCrawler(config)
	
	// クロール開始時刻を記録
	startTime := time.Now()
	
	// クロールを実行
	startURL := "http://localhost:8080/"
	fmt.Printf("📍 開始URL: %s\n", startURL)
	fmt.Printf("⚙️  設定: 最大深度=%d, 最大ページ数=%d, 並列数=%d\n\n",
		config.MaxDepth, config.MaxPages, config.MaxConcurrent)
	
	err := crawler.Crawl(startURL)
	if err != nil {
		fmt.Printf("❌ エラー: %v\n", err)
		os.Exit(1)
	}
	
	// クロール時間を計算
	duration := time.Since(startTime)
	
	// 統計情報を取得・表示
	stats := crawler.GetStatistics(duration)
	crawler.PrintStatistics(stats)
	
	// 結果をJSONファイルに出力
	fmt.Println()
	err = crawler.ExportJSON("crawl_result.json")
	if err != nil {
		fmt.Printf("⚠️  JSON出力エラー: %v\n", err)
	}
	
	fmt.Println("\n🎉 クロールが正常に完了しました！")
}
