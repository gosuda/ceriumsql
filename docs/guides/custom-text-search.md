# Full-Text Search and Custom Analyzers

Postgres full-text search works with `'simple'` and the built-in Go Snowball stemmers (`english`, `french`, etc.).

Snowball doesn't cover Korean or Japanese. In Korean, particles attach directly to nouns like `배송이` or `배송을`, so `'simple'` won't match `'배송'` against `'배송이'`. You can plug in a custom Go tokenizer under a Postgres text search config name instead.

## Registering a Go analyzer

```go
type TextSearchToken struct {
	Lexeme   string
	Position uint16 // 1-based, 0 auto-increments
	Weight   byte   // 'A'..'D', 0 defaults to 'D'
}

type TextSearchAnalyzer func(ctx context.Context, input string) ([]TextSearchToken, error)
```

If you only need token strings, wrap a simpler function with `SimpleTextSearchAnalyzer`:

```go
func koBigrams(_ context.Context, input string) ([]string, error) {
	var out []string
	for _, word := range strings.Fields(input) {
		runes := []rune(word)
		if len(runes) < 2 {
			out = append(out, word)
			continue
		}
		for i := 0; i < len(runes)-1; i++ {
			out = append(out, string(runes[i:i+2]))
		}
	}
	return out, nil
}

db, err := ceriumsql.Open(ctx, ceriumsql.OpenOptions{
	Directory: dir,
	Clock:     localclock.New(),
	TextSearchAnalyzers: map[string]ceriumsql.TextSearchAnalyzer{
		"ko_bigram": ceriumsql.SimpleTextSearchAnalyzer(koBigrams),
	},
})
```

You can also add or remove configs after opening the DB with `db.RegisterTextSearchAnalyzer` and `db.UnregisterTextSearchAnalyzer`. If an analyzer returns an error, the SQL statement fails with that error.

Bigrams are noisy (e.g. `배송이` also emits `송이`) and don't strip punctuation. For real Korean or Japanese search you'll probably want a morphological analyzer like Kagome (pure Go for Japanese) or Kiwi (Korean, via cgo or a sidecar service) using `TextSearchAnalyzer` directly.

## SQL usage

Once registered, the config name works anywhere Postgres takes a `regconfig` (`to_tsvector`, `to_tsquery`, `plainto_tsquery`, `SET default_text_search_config`). Query operators (`&`, `|`, `!`, `<->`) are still parsed by CeriumSQL and only individual terms go to your analyzer.

```sql
CREATE TABLE tickets (
    id BIGINT PRIMARY KEY,
    body TEXT NOT NULL,
    tsv TSVECTOR NOT NULL
);

CREATE INDEX tickets_tsv_idx ON tickets USING gin (tsv);

INSERT INTO tickets (id, body, tsv)
VALUES (1, '배송이 하루 늦어졌습니다', to_tsvector('ko_bigram', '배송이 하루 늦어졌습니다'));

SELECT id, ts_rank(tsv, q) AS score
FROM tickets, to_tsquery('ko_bigram', '배송 & 하루') AS q
WHERE tsv @@ q
ORDER BY score DESC;
```

## Stopwords and positions

Skip stopwords by omitting them from the returned slice or leaving `Lexeme` empty (empty tokens are ignored in both `to_tsvector` and `to_tsquery`).

Explicit `Position` values are mainly useful when an analyzer outputs multiple tokens for the same word and you still want `<->` phrase queries to match.
