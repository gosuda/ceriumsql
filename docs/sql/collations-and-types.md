# Data Types and Collations

Most Postgres 18 types work, including JSONB, arrays, ranges/multiranges, network and geometry types, enums, composites, and domains. Heap types (`tid`, `xid`, etc.) and `xml` aren't supported.

<!-- doctest -->
```sql
CREATE DOMAIN nonneg_int AS INT CHECK (VALUE >= 0);

CREATE TABLE bookings (
    id INT PRIMARY KEY,
    guests nonneg_int NOT NULL,
    stay DATERANGE NOT NULL
);

INSERT INTO bookings VALUES (1, 2, '[2026-05-01, 2026-05-05)'::daterange);
SELECT id, stay @> DATE '2026-05-03' FROM bookings;
```

## ICU collations

Binary collations (`"C"`, `"POSIX"`, `"default"`) work as in Postgres. We also bundle pure-Go ICU collations backed by `golang.org/x/text/collate` so builds don't need CGo or a system `libicu`.

Predefined collations:

| Name | Locale / tags | Deterministic | Notes |
| --- | --- | --- | --- |
| `"unicode"`, `"pg_unicode_fast"`, `"und-x-icu"` | `und` | Yes | Root Unicode order |
| `"en-US-x-icu"`, `"ko-KR-x-icu"`, `"ja-JP-x-icu"`, `"de-DE-x-icu"`, `"fr-FR-x-icu"`, `"es-ES-x-icu"`, `"zh-CN-x-icu"` | BCP-47 | Yes | Locale sorting (`'a' < 'A' < 'b'`, `가나다 < 나비 < 바다`) |
| `"und-u-ks-level2"`, `"en-US-u-ks-level2"`, `"ko-KR-u-ks-level2"` | `ks-level2` | No | Case-insensitive equality and indexes |
| `"und-u-kn-true"`, `"en-US-u-kn-true"` | `kn-true` | Yes | Natural numeric order (`'v2' < 'v10'`) |

Custom ICU collations accept BCP-47 locales with `-u-ks-level1`..`level4`, `-u-kn-true`, and `-u-kc-false` (`CREATE COLLATION name FROM existing` works too). `PROVIDER = libc`, custom `RULES`, `ALTER COLLATION`, and `CREATE CONVERSION` return `0A000`.

Non-deterministic collations work on B-tree indexed columns:

<!-- doctest -->
```sql
CREATE COLLATION ci_en (
    provider = icu,
    locale = 'en-US-u-ks-level2',
    deterministic = false
);

CREATE TABLE members (
    id INT PRIMARY KEY,
    email TEXT COLLATE ci_en NOT NULL
);
CREATE INDEX members_email_idx ON members (email);

INSERT INTO members VALUES (1, 'Park@Example.net'), (2, 'park@example.net');
SELECT count(*) FROM members WHERE email = 'PARK@example.net';
```

## Full-text search

`'simple'` and the standard Postgres Snowball stemmers (`'english'`, `'french'`, `'german'`, `'spanish'`, etc.) are built in. See [custom-text-search.md](../guides/custom-text-search.md) if you need Korean, Japanese, or a custom Go tokenizer.
