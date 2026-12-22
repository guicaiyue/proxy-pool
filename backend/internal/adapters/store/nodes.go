package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const nodeCols = `node_key, name, protocol, server, port, transport, security, config, country, country_source,
	disabled, tags, note, dns_servers, first_seen_at, last_seen_at, updated_at, revision`

type nodeRow struct {
	base    domain.NodeBase
	config  map[string]any
	rev     int64
	first   time.Time
	last    time.Time
	updated time.Time
}

func scanNodeRow(sc interface{ Scan(...any) error }) (nodeRow, error) {
	var row nodeRow
	var transportRaw, securityRaw, configRaw, tagsRaw, dnsRaw string
	var disabled int
	var first, last, updated string
	var rev int64
	if err := sc.Scan(&row.base.Key, &row.base.Name, &row.base.Protocol, &row.base.Server, &row.base.Port,
		&transportRaw, &securityRaw, &configRaw, &row.base.Country, &row.base.CountrySource, &disabled,
		&tagsRaw, &row.base.Note, &dnsRaw, &first, &last, &updated, &rev); err != nil {
		return nodeRow{}, err
	}
	if strings.TrimSpace(transportRaw) != "" {
		if err := decodeUseNumber([]byte(transportRaw), &row.base.Transport); err != nil {
			return nodeRow{}, fmt.Errorf("store: decode node transport: %w", err)
		}
	}
	if strings.TrimSpace(securityRaw) != "" {
		if err := decodeUseNumber([]byte(securityRaw), &row.base.Security); err != nil {
			return nodeRow{}, fmt.Errorf("store: decode node security: %w", err)
		}
	}
	row.base.Transport = row.base.Transport.Normalize()
	row.base.Security = row.base.Security.Normalize()
	row.config = map[string]any{}
	if strings.TrimSpace(configRaw) != "" {
		if err := decodeUseNumber([]byte(configRaw), &row.config); err != nil {
			return nodeRow{}, fmt.Errorf("store: decode node config: %w", err)
		}
	}
	row.base.Disabled = disabled == 1
	row.base.Tags = []string{}
	if strings.TrimSpace(tagsRaw) != "" {
		_ = decodeUseNumber([]byte(tagsRaw), &row.base.Tags)
	}
	if row.base.Tags == nil {
		row.base.Tags = []string{}
	}
	row.base.DNSServers = []string{}
	if strings.TrimSpace(dnsRaw) != "" {
		_ = decodeUseNumber([]byte(dnsRaw), &row.base.DNSServers)
	}
	if row.base.DNSServers == nil {
		row.base.DNSServers = []string{}
	}
	row.base.Revision = revisionString(rev)
	row.rev = rev
	row.first = parseTime(first)
	row.last = parseTime(last)
	row.updated = parseTime(updated)
	row.base.FirstSeenAt = row.first
	row.base.LastSeenAt = row.last
	return row, nil
}

// nodeSourceRefs loads source memberships for a set of nodes.
func (s *Store) nodeSourceRefs(ctx context.Context, keys []domain.NodeKey) (map[domain.NodeKey][]domain.SourceRef, map[domain.NodeKey][]int64, error) {
	refs := map[domain.NodeKey][]domain.SourceRef{}
	sourceIDs := map[domain.NodeKey][]int64{}
	if len(keys) == 0 {
		return refs, sourceIDs, nil
	}
	args := make([]any, 0, len(keys))
	for _, k := range keys {
		args = append(args, string(k))
	}
	rows, err := s.r.QueryContext(ctx, `SELECT sn.node_key, sn.source_id, sn.present
		FROM source_nodes sn JOIN sources s ON s.id = sn.source_id
		WHERE sn.node_key IN (`+placeholders(len(keys))+`)
		ORDER BY s.priority ASC, s.id ASC`, args...)
	if err != nil {
		return nil, nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var key string
		var srcID int64
		var present int
		if err := rows.Scan(&key, &srcID, &present); err != nil {
			return nil, nil, mapDBErr(err)
		}
		k := domain.NodeKey(key)
		refs[k] = append(refs[k], domain.SourceRef{SourceID: srcID, Present: present == 1})
		if present == 1 {
			sourceIDs[k] = append(sourceIDs[k], srcID)
		}
	}
	return refs, sourceIDs, mapDBErr(rows.Err())
}

// healthRows loads health for a set of target ids of one kind.
func (s *Store) healthRows(ctx context.Context, kind string, ids []string) (map[string]domain.Health, error) {
	out := map[string]domain.Health{}
	if len(ids) == 0 {
		return out, nil
	}
	args := make([]any, 0, len(ids)+1)
	args = append(args, kind)
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := s.r.QueryContext(ctx, `SELECT `+healthCols+` FROM target_health WHERE target_kind = ? AND target_id IN (`+placeholders(len(ids))+`)`, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		h, id, err := scanHealth(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out[id] = h
	}
	return out, mapDBErr(rows.Err())
}

func (s *Store) nodeProfiles(ctx context.Context, keys []domain.NodeKey) (map[domain.NodeKey]domain.NodeProfile, error) {
	out := map[domain.NodeKey]domain.NodeProfile{}
	if len(keys) == 0 {
		return out, nil
	}
	args := make([]any, 0, len(keys))
	for _, k := range keys {
		args = append(args, string(k))
	}
	rows, err := s.r.QueryContext(ctx, `SELECT `+profileCols+` FROM node_profiles WHERE node_key IN (`+placeholders(len(keys))+`)`, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		key, p, err := scanProfile(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out[domain.NodeKey(key)] = p
	}
	return out, mapDBErr(rows.Err())
}

func (s *Store) assembleNodes(ctx context.Context, rows []nodeRow, includeStatus bool) ([]domain.Node, error) {
	keys := make([]domain.NodeKey, len(rows))
	ids := make([]string, len(rows))
	for i, r := range rows {
		keys[i] = r.base.Key
		ids[i] = string(r.base.Key)
	}
	refs, _, err := s.nodeSourceRefs(ctx, keys)
	if err != nil {
		return nil, err
	}
	var health map[string]domain.Health
	var profiles map[domain.NodeKey]domain.NodeProfile
	if includeStatus {
		health, err = s.healthRows(ctx, "node", ids)
		if err != nil {
			return nil, err
		}
		profiles, err = s.nodeProfiles(ctx, keys)
		if err != nil {
			return nil, err
		}
	}
	out := make([]domain.Node, 0, len(rows))
	for _, r := range rows {
		base := r.base
		base.Sources = refs[base.Key]
		if base.Sources == nil {
			base.Sources = []domain.SourceRef{}
		}
		n := domain.Node{NodeBase: base}
		if includeStatus {
			h, ok := health[string(base.Key)]
			if !ok {
				h = domain.Health{State: domain.HealthUnknown}
			}
			n.Health = h
			if p, ok := profiles[base.Key]; ok {
				pp := p
				n.Profile = &pp
			}
		}
		out = append(out, n)
	}
	return out, nil
}

// ListNodes returns one cursor page of nodes with health and profiles.
func (s *Store) ListNodes(ctx context.Context, filter app.NodeFilter, page app.Page) ([]domain.Node, string, error) {
	limit := page.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	query := `SELECT ` + prefixNodeCols("n") + ` FROM nodes n
		LEFT JOIN target_health th ON th.target_kind = 'node' AND th.target_id = n.node_key WHERE 1=1`
	var args []any
	if q := strings.TrimSpace(filter.Query); q != "" {
		pattern := likePattern(q)
		query += ` AND (n.name LIKE ? ESCAPE '\' OR n.node_key LIKE ? ESCAPE '\' OR n.server LIKE ? ESCAPE '\')`
		args = append(args, pattern, pattern, pattern)
	}
	if filter.Country != "" {
		query += ` AND n.country = ?`
		args = append(args, strings.ToUpper(strings.TrimSpace(filter.Country)))
	}
	if filter.Protocol != "" {
		query += ` AND n.protocol = ?`
		args = append(args, filter.Protocol)
	}
	if filter.SourceID > 0 {
		query += ` AND EXISTS (SELECT 1 FROM source_nodes sn WHERE sn.node_key = n.node_key AND sn.source_id = ? AND sn.present = 1)`
		args = append(args, filter.SourceID)
	}
	if filter.Health != "" {
		if filter.Health == domain.HealthUnknown {
			query += ` AND (th.state IS NULL OR th.state = 'unknown')`
		} else {
			query += ` AND th.state = ?`
			args = append(args, string(filter.Health))
		}
	}
	if filter.Tag != "" {
		query += ` AND EXISTS (SELECT 1 FROM json_each(n.tags) je WHERE je.value = ?)`
		args = append(args, filter.Tag)
	}
	if filter.Disabled != nil {
		query += ` AND n.disabled = ?`
		args = append(args, boolInt(*filter.Disabled))
	}
	if page.Cursor != "" {
		key, err := decodeCursor(page.Cursor)
		if err != nil {
			return nil, "", fmt.Errorf("%w: invalid cursor", domain.ErrInvalid)
		}
		query += ` AND n.node_key > ?`
		args = append(args, key)
	}
	query += ` ORDER BY n.node_key ASC LIMIT ?`
	args = append(args, limit+1)
	rows, err := s.r.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	nodeRows := make([]nodeRow, 0, limit)
	for rows.Next() {
		row, err := scanNodeRow(rows)
		if err != nil {
			return nil, "", mapDBErr(err)
		}
		nodeRows = append(nodeRows, row)
	}
	if err := rows.Err(); err != nil {
		return nil, "", mapDBErr(err)
	}
	next := ""
	if len(nodeRows) > limit {
		nodeRows = nodeRows[:limit]
		next = encodeCursor(string(nodeRows[len(nodeRows)-1].base.Key))
	}
	items, err := s.assembleNodes(ctx, nodeRows, true)
	if err != nil {
		return nil, "", err
	}
	return items, next, nil
}

func prefixNodeCols(alias string) string {
	cols := strings.Split(nodeCols, ",")
	for i, c := range cols {
		cols[i] = alias + "." + strings.TrimSpace(c)
	}
	return strings.Join(cols, ", ")
}

// GetNode returns one node with health and profile.
func (s *Store) GetNode(ctx context.Context, key domain.NodeKey) (domain.Node, error) {
	row, err := scanNodeRow(s.r.QueryRowContext(ctx, `SELECT `+nodeCols+` FROM nodes WHERE node_key = ?`, string(key)))
	if err != nil {
		return domain.Node{}, mapDBErr(err)
	}
	items, err := s.assembleNodes(ctx, []nodeRow{row}, true)
	if err != nil {
		return domain.Node{}, err
	}
	return items[0], nil
}

func (s *Store) nodeRowByKey(ctx context.Context, key domain.NodeKey) (nodeRow, error) {
	row, err := scanNodeRow(s.r.QueryRowContext(ctx, `SELECT `+nodeCols+` FROM nodes WHERE node_key = ?`, string(key)))
	if err != nil {
		return nodeRow{}, mapDBErr(err)
	}
	return row, nil
}

// GetNodeConfig returns the engine-facing config of one node.
func (s *Store) GetNodeConfig(ctx context.Context, key domain.NodeKey) (domain.NodeConfig, error) {
	row, err := s.nodeRowByKey(ctx, key)
	if err != nil {
		return domain.NodeConfig{}, err
	}
	_, sourceIDs, err := s.nodeSourceRefs(ctx, []domain.NodeKey{key})
	if err != nil {
		return domain.NodeConfig{}, err
	}
	srcDNS, err := s.sourceDNSServers(ctx)
	if err != nil {
		return domain.NodeConfig{}, err
	}
	return nodeConfigFromRow(row, sourceIDs[key], srcDNS), nil
}

// sourceDNSServers maps source id to its configured DNS server list.
func (s *Store) sourceDNSServers(ctx context.Context) (map[int64][]string, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT id, options FROM sources`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	out := map[int64][]string{}
	for rows.Next() {
		var id int64
		var raw string
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, mapDBErr(err)
		}
		opts := domain.DefaultSourceOptions()
		if strings.TrimSpace(raw) != "" {
			if err := decodeUseNumber([]byte(raw), &opts); err != nil {
				return nil, fmt.Errorf("store: decode source %d options: %w", id, err)
			}
		}
		if len(opts.DNSServers) > 0 {
			out[id] = append([]string{}, opts.DNSServers...)
		}
	}
	return out, mapDBErr(rows.Err())
}

// effectiveNodeDNS returns the node override when set, otherwise the DNS
// servers of the first present source (in priority order) that has a
// non-empty list.
func effectiveNodeDNS(nodeDNS []string, sourceIDs []int64, srcDNS map[int64][]string) []string {
	if len(nodeDNS) > 0 {
		return append([]string{}, nodeDNS...)
	}
	for _, id := range sourceIDs {
		if servers := srcDNS[id]; len(servers) > 0 {
			return append([]string{}, servers...)
		}
	}
	return []string{}
}

func nodeConfigFromRow(row nodeRow, sourceIDs []int64, srcDNS map[int64][]string) domain.NodeConfig {
	if sourceIDs == nil {
		sourceIDs = []int64{}
	}
	tags := row.base.Tags
	if tags == nil {
		tags = []string{}
	}
	cfg := row.config
	if cfg == nil {
		cfg = map[string]any{}
	}
	return domain.NodeConfig{
		Key:        row.base.Key,
		Name:       row.base.Name,
		Protocol:   row.base.Protocol,
		Server:     row.base.Server,
		Port:       row.base.Port,
		Transport:  row.base.Transport,
		Security:   row.base.Security,
		Country:    row.base.Country,
		Tags:       tags,
		Disabled:   row.base.Disabled,
		DNSServers: effectiveNodeDNS(row.base.DNSServers, sourceIDs, srcDNS),
		SourceIDs:  sourceIDs,
		Config:     cfg,
	}
}

// ListNodeConfigs returns all node configs ordered by node_key.
func (s *Store) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+nodeCols+` FROM nodes ORDER BY node_key`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	nodeRows := make([]nodeRow, 0)
	keys := make([]domain.NodeKey, 0)
	for rows.Next() {
		row, err := scanNodeRow(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		nodeRows = append(nodeRows, row)
		keys = append(keys, row.base.Key)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	_, sourceIDs, err := s.nodeSourceRefs(ctx, keys)
	if err != nil {
		return nil, err
	}
	srcDNS, err := s.sourceDNSServers(ctx)
	if err != nil {
		return nil, err
	}
	// Exit profiles feed routing-only country and IP-family filters; a node
	// without a profile keeps empty fields and is excluded by a set family gate.
	profiles, err := s.nodeProfiles(ctx, keys)
	if err != nil {
		return nil, err
	}
	out := make([]domain.NodeConfig, 0, len(nodeRows))
	for _, row := range nodeRows {
		cfg := nodeConfigFromRow(row, sourceIDs[row.base.Key], srcDNS)
		if p, ok := profiles[cfg.Key]; ok {
			cfg.ExitIP = p.ExitIP
			cfg.ExitCountry = p.Country
		}
		out = append(out, cfg)
	}
	return out, nil
}

// UpdateNode mutates a node's user-managed fields (disabled, tags, note,
// country) and bumps its revision when something changed.
func (s *Store) UpdateNode(ctx context.Context, key domain.NodeKey, mutate func(*domain.Node) error) (domain.Node, error) {
	var out domain.Node
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		n, err := tx.GetNode(ctx, key)
		if err != nil {
			return err
		}
		if err := mutate(&n); err != nil {
			return err
		}
		_, err = tx.persistNodeMutation(ctx, key, n)
		if err != nil {
			return err
		}
		updated, err := tx.GetNode(ctx, key)
		if err != nil {
			return err
		}
		out = updated
		return nil
	})
	return out, err
}

// persistNodeMutation writes the mutable node fields when they differ.
func (s *Store) persistNodeMutation(ctx context.Context, key domain.NodeKey, n domain.Node) (bool, error) {
	row, err := s.nodeRowByKey(ctx, key)
	if err != nil {
		return false, err
	}
	if n.Tags == nil {
		n.Tags = []string{}
	}
	if n.DNSServers == nil {
		n.DNSServers = []string{}
	}
	changed := row.base.Disabled != n.Disabled || row.base.Note != n.Note || row.base.Country != n.Country ||
		row.base.CountrySource != n.CountrySource || row.base.Name != n.Name || !stringSlicesEqual(row.base.Tags, n.Tags) ||
		!stringSlicesEqual(row.base.DNSServers, n.DNSServers)
	if !changed {
		return false, nil
	}
	tagsRaw, _ := jsonMarshal(n.Tags)
	dnsRaw, _ := jsonMarshal(n.DNSServers)
	_, err = s.w.ExecContext(ctx, `UPDATE nodes SET name=?, disabled=?, tags=?, note=?, country=?, country_source=?, dns_servers=?, updated_at=?, revision=? WHERE node_key=?`,
		n.Name, boolInt(n.Disabled), string(tagsRaw), n.Note, n.Country, n.CountrySource, string(dnsRaw), fmtTime(nowUTC()), row.rev+1, string(key))
	if err != nil {
		return false, mapDBErr(err)
	}
	return true, nil
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// UpdateNodesBulk applies mutate to each key atomically.
func (s *Store) UpdateNodesBulk(ctx context.Context, keys []domain.NodeKey, mutate func(*domain.Node)) ([]domain.Node, error) {
	out := make([]domain.Node, 0, len(keys))
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		for _, key := range keys {
			n, err := tx.GetNode(ctx, key)
			if err != nil {
				return err
			}
			mutate(&n)
			if _, err := tx.persistNodeMutation(ctx, key, n); err != nil {
				return err
			}
			updated, err := tx.GetNode(ctx, key)
			if err != nil {
				return err
			}
			out = append(out, updated)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Health --------------------------------------------------------------------

const healthCols = `target_kind, target_id, state, latency_ms, checked_at, success_streak, fail_streak, last_error, stale, source, cooldown_until, updated_at`

func scanHealth(sc interface{ Scan(...any) error }) (domain.Health, string, error) {
	var h domain.Health
	var kind, id, state, lastError, source, updated string
	var latency sql.NullInt64
	var checked, cooldown sql.NullString
	var stale int
	if err := sc.Scan(&kind, &id, &state, &latency, &checked, &h.SuccessStreak, &h.FailStreak, &lastError, &stale, &source, &cooldown, &updated); err != nil {
		return domain.Health{}, "", err
	}
	h.State = domain.HealthState(state)
	if latency.Valid {
		v := latency.Int64
		h.LatencyMS = &v
	}
	h.CheckedAt = parseTimePtr(checked)
	h.LastError = lastError
	h.Stale = stale == 1
	h.Source = source
	h.CooldownUntil = parseTimePtr(cooldown)
	return h, id, nil
}

func normalizeHealth(h domain.Health) domain.Health {
	if h.State == "" {
		h.State = domain.HealthUnknown
	}
	return h
}

func (s *Store) writeHealth(ctx context.Context, kind, id string, h domain.Health) error {
	h = normalizeHealth(h)
	var latency any
	if h.LatencyMS != nil {
		latency = *h.LatencyMS
	}
	_, err := s.w.ExecContext(ctx, `INSERT INTO target_health (target_kind, target_id, state, latency_ms, checked_at, success_streak, fail_streak, last_error, stale, source, cooldown_until, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(target_kind, target_id) DO UPDATE SET state=excluded.state, latency_ms=excluded.latency_ms,
			checked_at=excluded.checked_at, success_streak=excluded.success_streak, fail_streak=excluded.fail_streak,
			last_error=excluded.last_error, stale=excluded.stale, source=excluded.source,
			cooldown_until=excluded.cooldown_until, updated_at=excluded.updated_at`,
		kind, id, string(h.State), latency, fmtTimePtr(h.CheckedAt), h.SuccessStreak, h.FailStreak, h.LastError,
		boolInt(h.Stale), h.Source, fmtTimePtr(h.CooldownUntil), fmtTime(nowUTC()))
	return mapDBErr(err)
}

// GetHealthIndex returns health for all nodes.
func (s *Store) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+healthCols+` FROM target_health WHERE target_kind = 'node'`)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer func() { _ = rows.Close() }()
	idx := domain.HealthIndex{}
	for rows.Next() {
		h, id, err := scanHealth(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		idx[domain.NodeKey(id)] = normalizeHealth(h)
	}
	return idx, mapDBErr(rows.Err())
}

// UpdateNodeHealth loads the node's health (unknown if absent), applies mutate
// and stores the result.
func (s *Store) UpdateNodeHealth(ctx context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error) {
	var out domain.Health
	err := s.inTxOrSelf(ctx, func(tx *Store) error {
		var exists int
		if err := tx.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes WHERE node_key = ?`, string(key)).Scan(&exists); err != nil {
			return mapDBErr(err)
		}
		if exists == 0 {
			return domain.ErrNotFound
		}
		h := domain.Health{State: domain.HealthUnknown}
		row := tx.r.QueryRowContext(ctx, `SELECT `+healthCols+` FROM target_health WHERE target_kind = 'node' AND target_id = ?`, string(key))
		cur, _, err := scanHealth(row)
		if err == nil {
			h = normalizeHealth(cur)
		} else if !errors.Is(err, sql.ErrNoRows) {
			return mapDBErr(err)
		}
		if err := mutate(&h); err != nil {
			return err
		}
		h = normalizeHealth(h)
		if err := tx.writeHealth(ctx, "node", string(key), h); err != nil {
			return err
		}
		out = h
		return nil
	})
	return out, err
}

// SetChainHealth stores the health record of a chain.
func (s *Store) SetChainHealth(ctx context.Context, chainID int64, health domain.Health) error {
	var exists int
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM chains WHERE id = ?`, chainID).Scan(&exists); err != nil {
		return mapDBErr(err)
	}
	if exists == 0 {
		return domain.ErrNotFound
	}
	return s.writeHealth(ctx, "chain", strconvInt64(chainID), health)
}

func (s *Store) chainHealth(ctx context.Context, chainID int64) (domain.Health, error) {
	row := s.r.QueryRowContext(ctx, `SELECT `+healthCols+` FROM target_health WHERE target_kind = 'chain' AND target_id = ?`, strconvInt64(chainID))
	h, _, err := scanHealth(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Health{State: domain.HealthUnknown}, nil
	}
	if err != nil {
		return domain.Health{}, mapDBErr(err)
	}
	return normalizeHealth(h), nil
}

// Node profiles -------------------------------------------------------------

const profileCols = `node_key, exit_ip, country, city, asn, org, latitude, longitude, network_type, geo_source,
	hosting, proxy, purity_score, purity_label, purity_factors, purity_rules_version, updated_at`

func scanProfile(sc interface{ Scan(...any) error }) (string, domain.NodeProfile, error) {
	var p domain.NodeProfile
	var key, factors, updated string
	var score int
	var lat, lon sql.NullFloat64
	var hosting, proxy int
	var factorList []domain.PurityFactor
	if err := sc.Scan(&key, &p.ExitIP, &p.Country, &p.City, &p.ASN, &p.Org, &lat, &lon, &p.NetworkType, &p.GeoSource,
		&hosting, &proxy, &score, &p.Purity.Label, &factors, &p.Purity.RulesVersion, &updated); err != nil {
		return "", domain.NodeProfile{}, err
	}
	if lat.Valid {
		v := lat.Float64
		p.Latitude = &v
	}
	if lon.Valid {
		v := lon.Float64
		p.Longitude = &v
	}
	p.Hosting = hosting == 1
	p.Proxy = proxy == 1
	p.Purity.Score = score
	if strings.TrimSpace(factors) != "" {
		_ = decodeUseNumber([]byte(factors), &factorList)
	}
	if factorList == nil {
		factorList = []domain.PurityFactor{}
	}
	p.Purity.Factors = factorList
	p.UpdatedAt = parseTime(updated)
	return key, p, nil
}

// GetNodeProfile returns (profile, found, error).
func (s *Store) GetNodeProfile(ctx context.Context, key domain.NodeKey) (domain.NodeProfile, bool, error) {
	_, p, err := scanProfile(s.r.QueryRowContext(ctx, `SELECT `+profileCols+` FROM node_profiles WHERE node_key = ?`, string(key)))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.NodeProfile{}, false, nil
	}
	if err != nil {
		return domain.NodeProfile{}, false, mapDBErr(err)
	}
	return p, true, nil
}

// PutNodeProfile inserts or replaces a node profile. The node must exist.
func (s *Store) PutNodeProfile(ctx context.Context, key domain.NodeKey, profile domain.NodeProfile) error {
	var exists int
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes WHERE node_key = ?`, string(key)).Scan(&exists); err != nil {
		return mapDBErr(err)
	}
	if exists == 0 {
		return domain.ErrNotFound
	}
	updated := profile.UpdatedAt
	if updated.IsZero() {
		updated = nowUTC()
	}
	factors := profile.Purity.Factors
	if factors == nil {
		factors = []domain.PurityFactor{}
	}
	factorsRaw, _ := jsonMarshal(factors)
	var lat, lon any
	if profile.Latitude != nil {
		lat = *profile.Latitude
	}
	if profile.Longitude != nil {
		lon = *profile.Longitude
	}
	_, err := s.w.ExecContext(ctx, `INSERT INTO node_profiles (node_key, exit_ip, country, city, asn, org, latitude, longitude,
		network_type, geo_source, hosting, proxy, purity_score, purity_label, purity_factors, purity_rules_version, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(node_key) DO UPDATE SET exit_ip=excluded.exit_ip, country=excluded.country, city=excluded.city,
			asn=excluded.asn, org=excluded.org, latitude=excluded.latitude, longitude=excluded.longitude,
			network_type=excluded.network_type, geo_source=excluded.geo_source, hosting=excluded.hosting, proxy=excluded.proxy,
			purity_score=excluded.purity_score, purity_label=excluded.purity_label,
			purity_factors=excluded.purity_factors, purity_rules_version=excluded.purity_rules_version, updated_at=excluded.updated_at`,
		string(key), profile.ExitIP, profile.Country, profile.City, profile.ASN, profile.Org, lat, lon,
		profile.NetworkType, profile.GeoSource, boolInt(profile.Hosting), boolInt(profile.Proxy), profile.Purity.Score,
		profile.Purity.Label, string(factorsRaw), profile.Purity.RulesVersion, fmtTime(updated))
	return mapDBErr(err)
}

func likePattern(q string) string {
	q = strings.ReplaceAll(q, `\`, `\\`)
	q = strings.ReplaceAll(q, `%`, `\%`)
	q = strings.ReplaceAll(q, `_`, `\_`)
	return "%" + q + "%"
}

func encodeCursor(key string) string {
	return base64.RawURLEncoding.EncodeToString([]byte("k:" + key))
}

func decodeCursor(cursor string) (string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", err
	}
	s := string(raw)
	if !strings.HasPrefix(s, "k:") {
		return "", errors.New("bad prefix")
	}
	return strings.TrimPrefix(s, "k:"), nil
}

func strconvInt64(n int64) string { return revisionString(n) }
