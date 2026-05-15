package githubpr

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Provider       string
	Repo           string
	BaseBranch     string
	AppID          int64
	InstallationID int64
	PrivateKeyFile string
	APIBaseURL     string
	CloneBaseURL   string
	BotName        string
	BotEmail       string
}

type Broker struct {
	cfg    Config
	http   *http.Client
	logger *slog.Logger
}

type CreateDraftPRInput struct {
	Title      string
	Body       string
	BranchName string
	Patch      []byte
	WorkRoot   string
	BaseBranch string
}

type PullRequest struct {
	Number     int       `json:"number"`
	URL        string    `json:"url"`
	HTMLURL    string    `json:"html_url"`
	State      string    `json:"state"`
	Draft      bool      `json:"draft"`
	Merged     bool      `json:"merged"`
	Title      string    `json:"title"`
	HeadRef    string    `json:"head_ref"`
	BaseRef    string    `json:"base_ref"`
	UpdatedAt  time.Time `json:"updated_at"`
	CommitSHA  string    `json:"commit_sha,omitempty"`
	BranchName string    `json:"branch_name,omitempty"`
}

func NewFromEnv(logger *slog.Logger) *Broker {
	if logger == nil {
		logger = slog.Default()
	}
	cfg := Config{
		Provider:       strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_PROVIDER")),
		Repo:           strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_REPO")),
		BaseBranch:     strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_BASE_BRANCH")),
		PrivateKeyFile: strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_PRIVATE_KEY_FILE")),
		APIBaseURL:     strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_API_BASE_URL")),
		CloneBaseURL:   strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_CLONE_BASE_URL")),
		BotName:        strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_BOT_NAME")),
		BotEmail:       strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_BOT_EMAIL")),
	}
	if cfg.Provider == "" {
		cfg.Provider = "github"
	}
	if cfg.BaseBranch == "" {
		cfg.BaseBranch = "main"
	}
	if cfg.APIBaseURL == "" {
		cfg.APIBaseURL = "https://api.github.com"
	}
	if cfg.CloneBaseURL == "" {
		cfg.CloneBaseURL = "https://github.com"
	}
	if cfg.BotName == "" {
		cfg.BotName = "autoscribe[bot]"
	}
	if cfg.BotEmail == "" {
		cfg.BotEmail = "autoscribe[bot]@users.noreply.github.com"
	}
	if v, err := strconv.ParseInt(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_APP_ID")), 10, 64); err == nil {
		cfg.AppID = v
	}
	if v, err := strconv.ParseInt(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_INSTALLATION_ID")), 10, 64); err == nil {
		cfg.InstallationID = v
	}
	return &Broker{cfg: cfg, http: &http.Client{Timeout: 20 * time.Second}, logger: logger}
}

func (b *Broker) Configured() bool {
	if b == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(b.cfg.Provider), "github") &&
		strings.TrimSpace(b.cfg.Repo) != "" &&
		b.cfg.AppID > 0 &&
		b.cfg.InstallationID > 0 &&
		strings.TrimSpace(b.cfg.PrivateKeyFile) != ""
}

func (b *Broker) Provider() string {
	if b == nil {
		return ""
	}
	return strings.TrimSpace(b.cfg.Provider)
}

func (b *Broker) Repo() string {
	if b == nil {
		return ""
	}
	return strings.TrimSpace(b.cfg.Repo)
}

func (b *Broker) DefaultBaseBranch() string {
	if b == nil || strings.TrimSpace(b.cfg.BaseBranch) == "" {
		return "main"
	}
	return strings.TrimSpace(b.cfg.BaseBranch)
}

func (b *Broker) CreateDraftPR(ctx context.Context, in CreateDraftPRInput) (PullRequest, error) {
	if !b.Configured() {
		return PullRequest{}, errors.New("github_pr_not_configured")
	}
	branch := strings.TrimSpace(in.BranchName)
	if branch == "" {
		return PullRequest{}, errors.New("branch_name_required")
	}
	base := strings.TrimSpace(in.BaseBranch)
	if base == "" {
		base = b.DefaultBaseBranch()
	}
	title := strings.TrimSpace(in.Title)
	if title == "" {
		return PullRequest{}, errors.New("title_required")
	}
	if len(in.Patch) == 0 {
		return PullRequest{}, errors.New("patch_required")
	}
	workRoot := strings.TrimSpace(in.WorkRoot)
	if workRoot == "" {
		return PullRequest{}, errors.New("work_root_required")
	}

	token, err := b.installationToken(ctx)
	if err != nil {
		return PullRequest{}, err
	}
	repoDir, err := b.prepareRepo(ctx, token, workRoot, base)
	if err != nil {
		return PullRequest{}, err
	}
	if err := b.checkoutBranch(ctx, repoDir, token, base, branch); err != nil {
		return PullRequest{}, err
	}
	if err := b.applyPatch(ctx, repoDir, in.Patch); err != nil {
		return PullRequest{}, err
	}
	if err := b.commitChanges(ctx, repoDir, title); err != nil {
		return PullRequest{}, err
	}
	sha, err := b.revParseHEAD(ctx, repoDir)
	if err != nil {
		return PullRequest{}, err
	}
	if err := b.pushBranch(ctx, repoDir, token, branch); err != nil {
		return PullRequest{}, err
	}
	pr, err := b.createPullRequest(ctx, token, title, strings.TrimSpace(in.Body), base, branch)
	if err != nil {
		return PullRequest{}, err
	}
	pr.CommitSHA = strings.TrimSpace(sha)
	pr.BranchName = branch
	return pr, nil
}

func (b *Broker) GetPullRequest(ctx context.Context, number int) (PullRequest, error) {
	if !b.Configured() {
		return PullRequest{}, errors.New("github_pr_not_configured")
	}
	if number <= 0 {
		return PullRequest{}, errors.New("pr_number_required")
	}
	token, err := b.installationToken(ctx)
	if err != nil {
		return PullRequest{}, err
	}
	owner, repo, err := parseRepo(strings.TrimSpace(b.cfg.Repo))
	if err != nil {
		return PullRequest{}, err
	}
	var resp struct {
		Number    int    `json:"number"`
		URL       string `json:"url"`
		HTMLURL   string `json:"html_url"`
		State     string `json:"state"`
		Draft     bool   `json:"draft"`
		Merged    bool   `json:"merged"`
		Title     string `json:"title"`
		UpdatedAt string `json:"updated_at"`
		Head      struct {
			Ref string `json:"ref"`
		} `json:"head"`
		Base struct {
			Ref string `json:"ref"`
		} `json:"base"`
	}
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d", owner, repo, number)
	if err := b.apiJSON(ctx, token, http.MethodGet, path, nil, &resp); err != nil {
		return PullRequest{}, err
	}
	out := PullRequest{
		Number:     resp.Number,
		URL:        strings.TrimSpace(resp.URL),
		HTMLURL:    strings.TrimSpace(resp.HTMLURL),
		State:      strings.TrimSpace(resp.State),
		Draft:      resp.Draft,
		Merged:     resp.Merged,
		Title:      strings.TrimSpace(resp.Title),
		HeadRef:    strings.TrimSpace(resp.Head.Ref),
		BaseRef:    strings.TrimSpace(resp.Base.Ref),
		BranchName: strings.TrimSpace(resp.Head.Ref),
	}
	if t, err := time.Parse(time.RFC3339, strings.TrimSpace(resp.UpdatedAt)); err == nil {
		out.UpdatedAt = t.UTC()
	}
	return out, nil
}

func parseRepo(raw string) (string, string, error) {
	parts := strings.Split(strings.Trim(strings.TrimSpace(raw), "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", errors.New("invalid_repo")
	}
	return parts[0], parts[1], nil
}

func (b *Broker) installationToken(ctx context.Context) (string, error) {
	jwt, err := b.appJWT()
	if err != nil {
		return "", err
	}
	path := fmt.Sprintf("/app/installations/%d/access_tokens", b.cfg.InstallationID)
	var resp struct {
		Token string `json:"token"`
	}
	if err := b.apiJSONWithAuth(ctx, "Bearer "+jwt, http.MethodPost, path, map[string]any{}, &resp); err != nil {
		return "", err
	}
	if strings.TrimSpace(resp.Token) == "" {
		return "", errors.New("installation_token_missing")
	}
	return strings.TrimSpace(resp.Token), nil
}

func (b *Broker) appJWT() (string, error) {
	pemBytes, err := os.ReadFile(strings.TrimSpace(b.cfg.PrivateKeyFile))
	if err != nil {
		return "", err
	}
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return "", errors.New("github_app_private_key_invalid_pem")
	}
	var key *rsa.PrivateKey
	if parsed, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		key = parsed
	} else if parsedAny, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := parsedAny.(*rsa.PrivateKey)
		if !ok {
			return "", errors.New("github_app_private_key_not_rsa")
		}
		key = rsaKey
	} else {
		return "", errors.New("github_app_private_key_parse_failed")
	}
	enc := base64.RawURLEncoding
	header, _ := json.Marshal(map[string]any{"alg": "RS256", "typ": "JWT"})
	now := time.Now().Unix()
	claims, _ := json.Marshal(map[string]any{"iat": now - 60, "exp": now + 540, "iss": b.cfg.AppID})
	unsigned := enc.EncodeToString(header) + "." + enc.EncodeToString(claims)
	h := sha256.Sum256([]byte(unsigned))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, h[:])
	if err != nil {
		return "", err
	}
	return unsigned + "." + enc.EncodeToString(sig), nil
}

func (b *Broker) apiJSON(ctx context.Context, token string, method string, path string, reqBody any, out any) error {
	return b.apiJSONWithAuth(ctx, "Bearer "+token, method, path, reqBody, out)
}

func (b *Broker) apiJSONWithAuth(ctx context.Context, authz string, method string, path string, reqBody any, out any) error {
	base := strings.TrimRight(strings.TrimSpace(b.cfg.APIBaseURL), "/")
	u := base + path
	var body io.Reader
	if reqBody != nil {
		buf, _ := json.Marshal(reqBody)
		body = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("Authorization", authz)
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := b.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	bts, err := io.ReadAll(io.LimitReader(res.Body, 512_000))
	if err != nil {
		return err
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("github_api_http_%d: %s", res.StatusCode, truncateAPI(string(bts), 300))
	}
	if out == nil || len(bts) == 0 {
		return nil
	}
	if err := json.Unmarshal(bts, out); err != nil {
		return err
	}
	return nil
}

func (b *Broker) prepareRepo(ctx context.Context, token string, workRoot string, base string) (string, error) {
	owner, repo, err := parseRepo(b.cfg.Repo)
	if err != nil {
		return "", err
	}
	repoDir := filepath.Join(workRoot, "git", owner, repo)
	if err := os.MkdirAll(filepath.Dir(repoDir), 0o755); err != nil {
		return "", err
	}
	cloneURL := strings.TrimRight(strings.TrimSpace(b.cfg.CloneBaseURL), "/") + "/" + owner + "/" + repo + ".git"
	if _, err := os.Stat(filepath.Join(repoDir, ".git")); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if err := b.runGit(ctx, "", token, "clone", "--quiet", cloneURL, repoDir); err != nil {
			return "", err
		}
	}
	if err := b.runGit(ctx, repoDir, token, "fetch", "--quiet", "origin", base); err != nil {
		return "", err
	}
	if err := b.runGit(ctx, repoDir, token, "checkout", "--quiet", "-B", base, "origin/"+base); err != nil {
		return "", err
	}
	if err := b.runGit(ctx, repoDir, token, "reset", "--hard", "origin/"+base); err != nil {
		return "", err
	}
	if err := b.runGit(ctx, repoDir, token, "clean", "-fd"); err != nil {
		return "", err
	}
	return repoDir, nil
}

func (b *Broker) checkoutBranch(ctx context.Context, repoDir string, token string, base string, branch string) error {
	return b.runGit(ctx, repoDir, token, "checkout", "--quiet", "-B", branch, "origin/"+base)
}

func (b *Broker) applyPatch(ctx context.Context, repoDir string, patch []byte) error {
	tmp, err := os.CreateTemp(repoDir, ".autoscribe-*.patch")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer func() { _ = os.Remove(name) }()
	if _, err := tmp.Write(patch); err != nil {
		_ = tmp.Close()
		return err
	}
	_ = tmp.Close()
	if err := b.runGit(ctx, repoDir, "", "apply", "--check", "--whitespace=nowarn", name); err != nil {
		return err
	}
	if err := b.runGit(ctx, repoDir, "", "apply", "--whitespace=nowarn", name); err != nil {
		return err
	}
	return nil
}

func (b *Broker) commitChanges(ctx context.Context, repoDir string, title string) error {
	if err := b.runGit(ctx, repoDir, "", "add", "-A"); err != nil {
		return err
	}
	out, err := b.runGitOutput(ctx, repoDir, "", "status", "--porcelain")
	if err != nil {
		return err
	}
	if strings.TrimSpace(out) == "" {
		return errors.New("patch_applied_no_changes")
	}
	msg := strings.TrimSpace(title)
	if msg == "" {
		msg = "autoscribe: draft PR proposal"
	}
	return b.runGitWithEnv(ctx, repoDir, nil, "", "-c", "user.name="+b.cfg.BotName, "-c", "user.email="+b.cfg.BotEmail, "commit", "--quiet", "-m", msg)
}

func (b *Broker) revParseHEAD(ctx context.Context, repoDir string) (string, error) {
	out, err := b.runGitOutput(ctx, repoDir, "", "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

func (b *Broker) pushBranch(ctx context.Context, repoDir string, token string, branch string) error {
	return b.runGit(ctx, repoDir, token, "push", "--quiet", "-u", "origin", branch)
}

func (b *Broker) createPullRequest(ctx context.Context, token string, title string, body string, base string, branch string) (PullRequest, error) {
	owner, repo, err := parseRepo(b.cfg.Repo)
	if err != nil {
		return PullRequest{}, err
	}
	var resp struct {
		Number    int    `json:"number"`
		URL       string `json:"url"`
		HTMLURL   string `json:"html_url"`
		State     string `json:"state"`
		Draft     bool   `json:"draft"`
		Title     string `json:"title"`
		UpdatedAt string `json:"updated_at"`
		Head      struct {
			Ref string `json:"ref"`
		} `json:"head"`
		Base struct {
			Ref string `json:"ref"`
		} `json:"base"`
	}
	payload := map[string]any{
		"title": title,
		"body":  body,
		"head":  owner + ":" + branch,
		"base":  base,
		"draft": true,
	}
	path := fmt.Sprintf("/repos/%s/%s/pulls", owner, repo)
	if err := b.apiJSON(ctx, token, http.MethodPost, path, payload, &resp); err != nil {
		return PullRequest{}, err
	}
	out := PullRequest{
		Number:     resp.Number,
		URL:        strings.TrimSpace(resp.URL),
		HTMLURL:    strings.TrimSpace(resp.HTMLURL),
		State:      strings.TrimSpace(resp.State),
		Draft:      resp.Draft,
		Title:      strings.TrimSpace(resp.Title),
		HeadRef:    strings.TrimSpace(resp.Head.Ref),
		BaseRef:    strings.TrimSpace(resp.Base.Ref),
		BranchName: branch,
	}
	if t, err := time.Parse(time.RFC3339, strings.TrimSpace(resp.UpdatedAt)); err == nil {
		out.UpdatedAt = t.UTC()
	}
	return out, nil
}

func (b *Broker) runGit(ctx context.Context, repoDir string, token string, args ...string) error {
	_, err := b.runGitOutput(ctx, repoDir, token, args...)
	return err
}

func (b *Broker) runGitOutput(ctx context.Context, repoDir string, token string, args ...string) (string, error) {
	return b.runGitWithEnvOutput(ctx, repoDir, nil, token, args...)
}

func (b *Broker) runGitWithEnv(ctx context.Context, repoDir string, extraEnv []string, token string, args ...string) error {
	_, err := b.runGitWithEnvOutput(ctx, repoDir, extraEnv, token, args...)
	return err
}

func (b *Broker) runGitWithEnvOutput(ctx context.Context, repoDir string, extraEnv []string, token string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	if strings.TrimSpace(repoDir) != "" {
		cmd.Dir = repoDir
	}
	env := os.Environ()
	env = append(env, extraEnv...)
	if strings.TrimSpace(token) != "" {
		headerKey := authHeaderKey(strings.TrimSpace(b.cfg.CloneBaseURL))
		headerVal := authHeaderValue(strings.TrimSpace(token))
		env = append(env,
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0="+headerKey,
			"GIT_CONFIG_VALUE_0="+headerVal,
		)
	}
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("git_%s_failed: %s", strings.Join(args, "_"), truncateAPI(string(out), 500))
	}
	return string(out), nil
}

func authHeaderKey(cloneBaseURL string) string {
	u, err := url.Parse(strings.TrimSpace(cloneBaseURL))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "http.https://github.com/.extraheader"
	}
	return "http." + u.Scheme + "://" + u.Host + "/.extraheader"
}

func authHeaderValue(token string) string {
	b64 := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + token))
	return "AUTHORIZATION: basic " + b64
}

func truncateAPI(s string, max int) string {
	t := strings.TrimSpace(s)
	if len(t) <= max {
		return t
	}
	return t[:max]
}
