# Encrypt

## Support Those Engines

> SeaTunnel Zeta<br/>
> Flink<br/>
> Spark

## Description

The Encrypt transform encrypts or decrypts string fields of each record with a symmetric AES algorithm. One input row produces one output row: the configured fields are replaced by their Base64 text and every other field is copied unchanged. The output schema and the table path are identical to the input, so the transform never adds, removes or reorders columns.

Only `string` columns can be processed. A configured column that exists in the input schema but is not `string` fails at job submission with an unsupported data type error; a configured name that is missing from the input schema fails with a field-not-found error. `null` values are skipped and stay `null`.

Encryption is not deterministic. Both algorithms generate a random initialization vector (IV) per value and store it at the beginning of the encoded output, so encrypting the same input twice produces different text. Decryption reads that IV back, which means the ciphertext produced by this transform can be decrypted with the same `key` and `algorithm` without any extra option. Integrity detection depends on the algorithm: with the default `AES_GCM`, a wrong key or a modified ciphertext is detected during decryption and fails the job; `AES_CBC` provides no integrity check, so a modified value may decrypt to garbage instead of failing (see the `algorithm` section).

:::caution
The `key` is part of the job configuration. Configuration files are copied between environments and are often visible in logs and job metadata, so treat the key as secret material and do not reuse a production key in test environments.
:::

## Options

| Name | Type | Required | Default | Description |
|------|------|----------|---------|-------------|
| fields | Array&lt;String&gt; | Yes | - | Columns to encrypt or decrypt. The list must not be empty and every name must be a `string` column of the input schema. |
| algorithm | String | No | `AES_GCM` | Cipher used for both encryption and decryption. Case-sensitive; see the accepted values below. |
| key | String | Yes | - | Base64-encoded AES key, with or without a `base64:` prefix. The decoded key must be 16, 24 or 32 bytes. |
| mode | String | No | `encrypt` | `encrypt` or `decrypt`. The comparison ignores case. |
| max_field_length | Integer | No | `10485760` | Maximum length of an input value in UTF-16 code units (the Java `String` length), measured on the plaintext in `encrypt` mode and on the Base64 text in `decrypt` mode, checked before the value is transformed. Must be greater than 0. |
| table_match_regex | String | No | `.*` | Match upstream table paths to which the transform-level rule applies. |
| table_transform | Array&lt;Map&gt; | No | `[]` | Complete rules for individual tables, selected by an exact `table_path`. |
| rule_match_mode | Enum | No | `FIRST_MATCH` | Select the first matching per-table rule or apply all matching rules in order. See the duplicate-path behavior below. |
| common options | - | No | - | Common transform options such as `plugin_input` and `plugin_output`. |

### fields [Array&lt;String&gt;]

A non-empty list of column names. Every name must exist in the input schema and must be a `string` column; the transform resolves the list to column indexes once, when it is created, so a non-string column or an unknown name fails at job submission with an unsupported data type or a field-not-found error. The order of the list does not affect the output, because each value is replaced in place.

Do not repeat a column name. A repeated entry is resolved to the same column index again, and the value is transformed once per occurrence, so a duplicated name encrypts (or decrypts) the value twice.

`null` values are passed through without change, so a null field stays null in the output.

### algorithm [String]

The symmetric cipher used for both directions. Two values are accepted, and the comparison is case-sensitive:

| Value | Cipher | Behavior |
|-------|--------|----------|
| `AES_GCM` | `AES/GCM/NoPadding` | Default. Authenticated encryption with a 128-bit authentication tag and a random 12-byte IV per value. |
| `AES_CBC` | `AES/CBC/PKCS5Padding` | CBC mode with PKCS5 padding and a random 16-byte IV per value. It provides confidentiality but no integrity check. |

`AES_GCM` is the default and should be preferred, because a wrong key or tampered ciphertext is detected during decryption. With `AES_CBC`, a wrong key usually produces padding errors, but tampered data may decrypt to garbage instead of failing. The encoded value is always `Base64(IV || ciphertext)`, so a value encrypted with one algorithm can only be decrypted with the same algorithm.

An unrecognized value (including `aes_gcm` in lowercase) is rejected when the transform processes its first record with an unsupported encrypt algorithm error.

### key [String]

The AES key, encoded in standard Base64. A `base64:` prefix is recognized only when it is at the very beginning of the value: it is stripped first, and the remaining encoded part is then trimmed of surrounding spaces. After decoding, the key must be exactly 16, 24 or 32 bytes, corresponding to AES-128, AES-192 and AES-256, and the same key works with both algorithms.

A blank key is rejected at job submission. When the transform processes its first record, the key is parsed and two separate errors are possible: text that is not valid Base64 fails with an invalid-encoding error, while valid Base64 that decodes to a length other than 16, 24 or 32 bytes fails with an error that reports the decoded byte length. Both errors quote the configured key value, so redact the message before sharing it.

**Example**

- `base64:AAAAAAAAAAAAAAAAAAAAAA==`
- `AAAAAAAAAAAAAAAAAAAAAA==`

Both forms are the same 16-byte key. The example key is all zero bytes and is only suitable for demonstration; generate a random key for real data.

### mode [String]

`encrypt` replaces each configured field with its ciphertext. `decrypt` replaces each configured field with the plaintext obtained from its ciphertext. The comparison ignores case, so `ENCRYPT` and `Decrypt` are accepted, but the default and the documented value are lowercase.

Any other value fails when the transform processes its first record with a `mode only support encrypt or decrypt` error. The transform does one direction only; to encrypt and then restore values, chain two Encrypt transforms as shown in the round-trip example below.

In `decrypt` mode, a field value that is not valid Base64 fails the job with a SeaTunnel illegal-argument error. The diagnostic reports the affected field generically and does not include the raw value, so it is safe to share in logs.

### max_field_length [Integer]

The maximum length of a configured field value, measured on the value that enters the transform: the plaintext in `encrypt` mode, the Base64 ciphertext in `decrypt` mode. The length is counted in UTF-16 code units — the Java `String` length — not in bytes; the same text can encode to a different number of bytes, so do not size this limit from a byte budget. The default is `10485760` UTF-16 code units. The value must be greater than `0`, which is validated at job submission on every rule where the option is set: the single-table rule, each `table_transform` entry, and the transform-level fallback when it is configured.

A value longer than the limit fails the job immediately with an illegal argument error that reports the actual length. The limit is applied per field and per row, and it is not a limit on the total row size.

### table_match_regex [String]

A Java regular expression matched against the whole upstream table path, such as `test.abc` or `database.schema.table`. The default `.*` matches every table path. This is the actual table path, not the dataset name in `plugin_input` or `plugin_output`.

This option selects the tables to which the transform-level rule applies. It does not restrict explicit `table_transform` entries, and it does not create a rule by itself: if no transform-level rule is configured, the regex has no effect.

### table_transform [Array&lt;Map&gt;]

A list of per-table rules; the default is an empty list. Each entry must have a non-blank `table_path` and is a complete rule: `fields` and `key` are required, while `algorithm`, `mode` and `max_field_length` are optional and fall back to their defaults rather than to the transform-level values. `table_path` is an exact path, not a regular expression.

An entry replaces the transform-level rule for its table, including when the table does not match `table_match_regex`. Options that are omitted in the entry therefore use the documented defaults, not the values configured at the transform level.

### rule_match_mode [Enum]

Controls multiple entries with the same exact `table_path`:

- Explicit `FIRST_MATCH`: use the first matching entry in list order.
- Explicit `ALL_MATCH`: apply all matching entries in list order. The output of one entry becomes the input of the next, so for this transform two encrypt entries encrypt the same value twice.

Although the option default is `FIRST_MATCH`, omitting the option rejects duplicate `table_path` entries during transform initialization. Set it explicitly if repeated paths are intentional. With unique paths, the default is sufficient.

### common options

Use `plugin_input` and `plugin_output` to connect this transform to upstream and downstream plugins. See [Transform Plugin](common-options/common-options.md) for common parameters.

## Multi-Table Configuration

For each input table, the effective rule is selected in this order:

1. Use the matching `table_transform` entry or entries, according to `rule_match_mode`.
2. Otherwise, apply the transform-level rule if one is configured and the table path matches `table_match_regex`.
3. Otherwise, pass the table's rows through unchanged.

The transform-level rule is mandatory in single-table mode, where no `table_transform` entry exists. With entries present, the transform-level rule becomes a fallback and is optional, but it must be either absent or complete: setting any one of `fields`, `key`, `algorithm`, `mode` or `max_field_length` at the transform level marks the fallback as configured, and a partially configured fallback — for example only `fields`, with valid entries present — is rejected at job submission with a `The transform level rule must be either absent or complete` error, before any row is read. A table without a matching entry and without an applicable transform-level rule is passed through with its schema and values unchanged, and it remains in the output.

A `table_transform` entry selects its table by exact `table_path` and replaces the transform-level rule for that table; the entry is validated on its own at submission time. The shared matching rules are described in [Multi-Table Transform](transform-multi-table.md).

## Examples

These batch configurations use FakeSource and Console. Install those connectors in your SeaTunnel distribution before running a saved configuration with `bin/seatunnel.sh --config <file> -e local`.

### Transform-level rule

Input: one row with `name = "value1"`. Output: the same row with `name` replaced by a 44-character Base64 ciphertext, because a 6-byte plaintext is padded to a 16-byte block and the 16-byte IV is stored with it. `id` and `age` are unchanged. Every run produces different text, because the IV is random.

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  FakeSource {
    plugin_output = "fake"
    parallelism = 1
    row.num = 1
    string.fake.mode = "template"
    string.template = ["value1"]
    schema {
      fields {
        id = "bigint"
        name = "string"
        age = "smallint"
      }
    }
  }
}

transform {
  FieldEncrypt {
    plugin_input = "fake"
    plugin_output = "encrypted"
    fields = ["name"]
    key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
    algorithm = "AES_CBC"
    mode = "encrypt"
  }
}

sink {
  Console {
    plugin_input = "encrypted"
  }
}
```

### Encrypt and decrypt in one job

Two Encrypt transforms are chained: the first encrypts `name`, the second decrypts it with the same key and algorithm. The final rows are identical to the source rows, which shows that the encoded value keeps everything decryption needs apart from the key.

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  FakeSource {
    plugin_output = "fake"
    parallelism = 1
    row.num = 1
    string.fake.mode = "template"
    string.template = ["value1"]
    schema {
      fields {
        id = "bigint"
        name = "string"
      }
    }
  }
}

transform {
  FieldEncrypt {
    plugin_input = "fake"
    plugin_output = "encrypted"
    fields = ["name"]
    key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
    algorithm = "AES_CBC"
    mode = "encrypt"
  }

  FieldEncrypt {
    plugin_input = "encrypted"
    plugin_output = "restored"
    fields = ["name"]
    key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
    algorithm = "AES_CBC"
    mode = "decrypt"
  }
}

sink {
  Console {
    plugin_input = "restored"
  }
}
```

### Transform-level rule with per-table rules

Each input table contains one row. The entry for `test.abc` encrypts both `name` and `address`. `test.xyz` is not listed in an entry and matches `table_match_regex`, so the transform-level rule encrypts `name` only. `test.www` does not match the regex, so its row is passed through unchanged.

| Table | Encrypted fields | Unchanged fields |
|-------|------------------|------------------|
| `test.abc` | `name`, `address` | `id` |
| `test.xyz` | `name` | `id`, `age` |
| `test.www` | none | `id`, `name`, `address` |

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  FakeSource {
    plugin_output = "fake"
    parallelism = 1
    tables_configs = [
      {
        string.fake.mode = "template"
        string.template = ["value1"]
        row.num = 1
        schema {
          table = "test.abc"
          columns = [
            { name = "id", type = "bigint" },
            { name = "name", type = "string" },
            { name = "address", type = "string" }
          ]
        }
      },
      {
        string.fake.mode = "template"
        string.template = ["value1"]
        row.num = 1
        schema {
          table = "test.xyz"
          columns = [
            { name = "id", type = "bigint" },
            { name = "name", type = "string" },
            { name = "age", type = "int" }
          ]
        }
      },
      {
        string.fake.mode = "template"
        string.template = ["value1"]
        row.num = 1
        schema {
          table = "test.www"
          columns = [
            { name = "id", type = "bigint" },
            { name = "name", type = "string" },
            { name = "address", type = "string" }
          ]
        }
      }
    ]
  }
}

transform {
  FieldEncrypt {
    plugin_input = "fake"
    plugin_output = "encrypted"
    table_match_regex = "test[.](abc|xyz)"
    fields = ["name"]
    key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
    algorithm = "AES_CBC"
    mode = "encrypt"

    table_transform = [
      {
        table_path = "test.abc"
        fields = ["name", "address"]
        key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
        algorithm = "AES_CBC"
        mode = "encrypt"
      }
    ]
  }
}

sink {
  Console {
    plugin_input = "encrypted"
  }
}
```
