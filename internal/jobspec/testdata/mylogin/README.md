# Login-file fixtures (LGP-1)

`credentials_test.go` reads MySQL login files (`.mylogin.cnf`) as MySQL's own clients read them. The expected
values come from MySQL's tools, not from goarchive's reader. They were captured once, on 2026-12-11, in throwaway
containers (`--rm`, `--network none`, no server started, nothing mounted), and the tests run offline.

A checkout does not keep a file's mode, so each test copies a fixture into a new file of mode 0600 before reading it.

## Images

| Image | Server version | Image ID |
|---|---|---|
| `percona/percona-server:8.0` | 8.0.46-37 | `sha256:a4ba7d1afd325f40bc6d65b6455fb4f15388638dfa39e3b85f9755755fd9ec2d` |
| `percona/percona-server:8.4` | 8.4.11-12 | `sha256:e95917e6dc1242a773e35a1d93f2ede275c9b48eab4354c446d64cefe6bb79be` |
| `percona/percona-server:9.7` | 9.7.2-3 | `sha256:7b1225974980bfb2f7eda4ee54f5d8fdf01e0a647741a26d6222f948470cb684` |

## Editor files: `editor-<version>.cnf`

Each file was written by `mysql_config_editor` on its image, with this script, run as
`docker run -i --rm --network none --entrypoint bash percona/percona-server:<version> -s < editor.sh`:

```bash
set -e
mkdir -p /tmp/ga
export MYSQL_TEST_LOGIN_FILE=/tmp/ga/mylogin.cnf
echo "VERSION $(mysqld --version)"
(sleep 1; printf '%s\n' 'pw1') | script -qc "mysql_config_editor set --login-path=plain --user=ga_plain --password" /dev/null >/dev/null
(sleep 1; printf '%s\n' 's3cr#t "pw\ x') | script -qc "mysql_config_editor set --login-path=quoted --user=ga_quoted --password" /dev/null >/dev/null
for p in plain quoted; do echo "SHOW $p"; my_print_defaults --no-defaults --login-path=$p --show $p; done
echo "PRINT"; mysql_config_editor print --all
echo "MODE $(stat -c '%a %s' $MYSQL_TEST_LOGIN_FILE)"
echo "B64 $(base64 -w0 $MYSQL_TEST_LOGIN_FILE)"
```

`my_print_defaults` reads the login file even under `--no-defaults`, and no other option file. On all three images
it read the same values, and each file is 208 bytes, mode 0600:

```
SHOW plain
--user=ga_plain
--password=pw1
SHOW quoted
--user=ga_quoted
--password=s3cr#t "pw\ x
```

`TestCredentialsEditorFiles` expects these values: `plain` gives user `ga_plain` and password `pw1`, and `quoted`
gives user `ga_quoted` and password `s3cr#t "pw\ x`, the password as typed.

## Rule files

`TestCredentialsRuleFiles` builds a login file for each parsing rule with `testestate.WriteLoginFile`, which
writes each line of its plaintext as one record. Each case's plaintext, login path and expected values are in
`ruleCases`. The expected values are what `my_print_defaults --no-defaults --login-path=<name> --show <name>`
printed for the same file on `percona/percona-server:8.4` (8.4.11-12). The files were passed in through `tar` on
stdin. For an option repeated across matching groups the tool prints every occurrence in order; `ruleCases` records
that sequence and the test asserts the last value.

| Case | `my_print_defaults` printed |
|---|---|
| unquoted, spaces trimmed | `--user=ga_rule`, `--password=plain pw` |
| single quotes | `--user=ga_rule`, `--password= quoted pw ` |
| double quotes and every escape | `--user=ga_rule`, `--password=a` LF `b` TAB `c` CR `d` BS `e f"g'h\i` |
| an unknown escape keeps both characters | `--user=ga_rule`, `--password=a\qb` |
| a final backslash is kept | `--user=ga_rule`, `--password=abc\` |
| a final backslash inside quotes is kept | `--user=ga_rule`, `--password=abc\` |
| an inline # or ; is data | `--user=ga_rule`, `--password=pw#x ;y` |
| whole-line comments and empty lines | `--user=ga_rule`, `--password=pw` |
| a group name matches without regard to case | `--user=ga_rule`, `--password=pw` |
| a longer or shorter group name does not match | `--user=ga_rule`, `--password=pw` |
| the last value across matching groups wins | `--user=first`, `--password=p1`, `--password=p2`, `--user=second` |
| spaces around a name and before ] | `--user=ga_rule`, `--password=pw` |
| unmatched quotes are kept | `--user='`, `--password="abc'` |
| an empty value is an empty password | `--user=ga_rule`, `--password=` |
| empty quotes are an empty password | `--user=ga_rule`, `--password=` |
| Latin-1 spaces | `--user=ga_rule`, `--password=pw` |
| group names compare as Latin-1 bytes | `--user=ga_rule`, `--password=pw` |
| UTF-8 letters are not folded | nothing |
| a named group without password beside a [client] that has one | `--user=ga_rule` |
| a bare password line is no value | `--user=ga_rule`, `--password` |
| no user | `--password=<the synthetic secret>` |
| an empty user | `--user=`, `--password=<the synthetic secret>` |
| an unknown login path | nothing |

Every run exited 0 and wrote nothing to stderr.

## The Latin-1 byte tables

One more `percona/percona-server:8.4` run read a probe file: a group `[<b>]` for each byte from 0x80 to 0xFF, read
back under the login path `<c>` for each such byte; and a group per byte from 0x01 to 0xFF holding
`password = <b>p<b>`. It measured the two tables MySQL's reader uses (`my_charset_latin1`), which goarchive's
reader copies:

- **Spaces**, trimmed around names and values and skipped before a line: 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x20 and
  0xA0. 0x85 is not a space.
- **Upper case**, for comparing group names: a–z match A–Z, and 0xE0–0xFE match 0xC0–0xDE, except 0xF7 and 0xD7.
  Every other byte matches only itself. A group name is compared as bytes, so a UTF-8 name matches only where these
  byte pairs say: `中` (E4 B8 AD) matches `[\xC4\xB8\xAD]`, and `été` does not match `ÉTÉ`.
