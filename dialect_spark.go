// Canonical-to-Spark SQL translation. The tier calls every function by the SQL
// name the MEOS-API catalog states, and MobilitySpark registers each function
// under that same name, which Spark resolves without regard to case (xMin
// answers Xmin), so no function name is rewritten. What differs is the quoting
// of identifiers and the name of the text type; and Spark Connect's Sql takes
// no bind parameters, so $N placeholders are inlined here.
package main

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// sparkIdent matches a double-quoted SQL identifier. The tier quotes identifiers
// Postgres-style ("name"); Spark SQL reads "..." as a string literal and quotes
// identifiers with backticks. All string literals reach Spark single-quoted (see
// sparkLiteral), so every double-quoted token is an identifier.
var sparkIdent = regexp.MustCompile(`"([^"]+)"`)

// sparkTextCast maps the SQL `text`/`jsonb` cast targets to Spark's `string`
// (Spark has neither type); the tier casts box accessors with `CAST(... AS text)`
// and the generic properties with `CAST(... AS jsonb)`.
var sparkTextCast = regexp.MustCompile(`(?i)\bAS\s+(text|jsonb)\b`)

// rewriteSparkSQL rewrites double-quoted identifiers to Spark's backtick quoting
// and the text casts to Spark's string; function names pass unchanged, as
// #duckBackend passes the whole statement to MobilityDuck.
func rewriteSparkSQL(sql string) string {
	sql = sparkIdent.ReplaceAllString(sql, "`$1`")
	return sparkTextCast.ReplaceAllString(sql, "AS string")
}

// inlineParams substitutes $N placeholders with literals (Spark Connect Sql has
// no bind parameters). Numbers inline directly; everything else is a quoted,
// escaped string literal.
func inlineParams(sql string, args []any) string {
	for i := len(args); i >= 1; i-- { // high-to-low so $1 does not match $10
		sql = strings.ReplaceAll(sql, "$"+strconv.Itoa(i), sparkLiteral(args[i-1]))
	}
	return sql
}

func sparkLiteral(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	default:
		return "'" + strings.ReplaceAll(fmt.Sprintf("%v", v), "'", "''") + "'"
	}
}
