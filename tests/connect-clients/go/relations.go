// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"time"

	"github.com/apache/spark-connect-go/v40/spark/sql"
	"github.com/apache/spark-connect-go/v40/spark/sql/functions"
	"github.com/apache/spark-connect-go/v40/spark/sql/types"
	"github.com/apache/spark-connect-go/v40/spark/sql/utils"
)

// relationChecks build plans from DataFrame calls (local relation, filter, project, aggregate,
// join, sort, limit, union, distinct, temp view): the relations a SQL string never sends.
// The server must answer them as it answers the same query written in SQL.
func relationChecks(ctx context.Context, spark sql.SparkSession) []result {
	local := func(rows [][]any, a, b string) (sql.DataFrame, error) {
		schema := types.StructOf(
			types.NewStructField(a, types.LONG),
			types.NewStructField(b, types.STRING),
		)
		return spark.CreateDataFrame(ctx, rows, schema)
	}
	flat := func(df sql.DataFrame, err error) ([]string, string) {
		if err != nil {
			return nil, firstLine(err.Error())
		}
		rows, err := df.Collect(ctx)
		if err != nil {
			return nil, firstLine(err.Error())
		}
		var out []string
		for _, r := range rows {
			var parts []string
			for _, v := range r.Values() {
				parts = append(parts, render(v))
			}
			out = append(out, fmt.Sprint(parts))
		}
		return out, ""
	}
	want := func(got []string, errMsg string, exp ...string) (string, string) {
		if errMsg != "" {
			return "error", errMsg
		}
		if !reflect.DeepEqual(got, exp) {
			return "fail", fmt.Sprintf("rows: want %v, got %v", exp, got)
		}
		return "pass", ""
	}
	data := [][]any{{1, "a"}, {2, "b"}, {3, "a"}}
	checks := []struct {
		name string
		run  func() (string, string)
	}{
		{"local_relation_collect", func() (string, string) {
			got, e := flat(local(data, "i", "s"))
			return want(got, e, "[1 a]", "[2 b]", "[3 a]")
		}},
		{"filter_select", func() (string, string) {
			df, err := local(data, "i", "s")
			if err != nil {
				return "error", firstLine(err.Error())
			}
			df, err = df.Filter(ctx, functions.Col("i").Gt(functions.Lit(types.Int64(1))))
			if err != nil {
				return "error", firstLine(err.Error())
			}
			got, e := flat(df.Select(ctx, functions.Upper(functions.Col("s")).Alias("u")))
			return want(got, e, "[B]", "[A]")
		}},
		{"group_by_agg", func() (string, string) {
			df, err := local(data, "i", "s")
			if err != nil {
				return "error", firstLine(err.Error())
			}
			agg, err := df.GroupBy(functions.Col("s")).Agg(ctx, functions.Sum(functions.Col("i")).Alias("t"))
			if err != nil {
				return "error", firstLine(err.Error())
			}
			got, e := flat(agg.Sort(ctx, functions.Col("s").Asc()))
			return want(got, e, "[a 4]", "[b 2]")
		}},
		{"order_by_limit", func() (string, string) {
			df, err := local(data, "i", "s")
			if err != nil {
				return "error", firstLine(err.Error())
			}
			ord, err := df.OrderBy(ctx, functions.Col("i").Desc())
			if err != nil {
				return "error", firstLine(err.Error())
			}
			got, e := flat(ord.Limit(ctx, 2), nil)
			return want(got, e, "[3 a]", "[2 b]")
		}},
		{"inner_join", func() (string, string) {
			l, err := local(data, "i", "s")
			if err != nil {
				return "error", firstLine(err.Error())
			}
			r, err := local([][]any{{2, "x"}, {3, "y"}}, "j", "t")
			if err != nil {
				return "error", firstLine(err.Error())
			}
			j, err := l.Join(ctx, r, functions.Col("i").Eq(functions.Col("j")), utils.JoinTypeInner)
			if err != nil {
				return "error", firstLine(err.Error())
			}
			got, e := flat(j.Sort(ctx, functions.Col("i").Asc()))
			return want(got, e, "[2 b 2 x]", "[3 a 3 y]")
		}},
		{"union_distinct", func() (string, string) {
			df, err := local(data, "i", "s")
			if err != nil {
				return "error", firstLine(err.Error())
			}
			u, err := df.Select(ctx, functions.Col("s"))
			if err != nil {
				return "error", firstLine(err.Error())
			}
			got, e := flat(u.Union(ctx, u).Distinct(ctx), nil)
			sort.Strings(got)
			return want(got, e, "[a]", "[b]")
		}},
		{"temp_view_round_trip", func() (string, string) {
			df, err := local(data, "i", "s")
			if err != nil {
				return "error", firstLine(err.Error())
			}
			if err := df.CreateOrReplaceTempView(ctx, "i5_view"); err != nil {
				return "error", firstLine(err.Error())
			}
			got, e := flat(spark.Sql(ctx, "SELECT count(*) FROM i5_view"))
			return want(got, e, "[3]")
		}},
	}
	var out []result
	for _, c := range checks {
		start := time.Now()
		status, detail := c.run()
		out = append(out, result{Name: "rel_" + c.name, Status: status, Detail: detail, Millis: time.Since(start).Milliseconds()})
	}
	return out
}
