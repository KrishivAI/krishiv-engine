// SPDX-License-Identifier: Apache-2.0
//
// The Arrow Flight SQL JDBC driver against `krishiv server` (design P3-T101 §0, §4.4 m11, §11).
// Run by `tests/scripts/flight_sql_jdbc.sh`, which `crates/krishiv-cli/tests/flight_sql.rs`
// (`jdbc_flight_sql_tpch_q1`) calls; that test compares what this prints with the Rust Flight
// SQL client's answer.
//
//   java -cp flight-sql-jdbc-driver.jar FlightSqlJdbc.java <url> <q1> <q1 with ?> <date for ?>
//     [<url with user= and password=> <url with another user=>]
//   java -cp flight-sql-jdbc-driver.jar FlightSqlJdbc.java tpch <url> <queries dir> <tpch dir>
//     runs q01.sql..q22.sql over the eight TPC-H Parquet files and prints TPCH q<n> <rows> <columns>
//   java -cp flight-sql-jdbc-driver.jar FlightSqlJdbc.java dbeaver <url>
//     walks the navigator as DBeaver's generic JDBC model does (IE-8c, `navigator` below)
//
// Prints, one per line:
//   QUERY <name>, then COL <label>|<java.sql.Types code>|<precision>|<scale> per column and
//     ROW <value>\t<value>... per row (decimals as plain strings, NULL as \N), for q1 run as a
//     Statement ("statement") and as a PreparedStatement with the date bound ("prepared", m11:
//     executeQuery on a parameterized prepared query must take the query path);
//   UPDATE <count after a CREATE TABLE, an INSERT of two rows by Statement.executeUpdate and an
//     INSERT of one by PreparedStatement.executeUpdate> (3 when each runs once);
//   COUNTS <the three executeUpdate results, comma-separated> (0,2,1: DDL none, an INSERT its rows);
//   TABLES <rows of getTables for the table>;
//   TYPES <the type names of getTypeInfo, comma-separated>;
//   CATALOGS, SCHEMAS <TABLE_CAT of getCatalogs, TABLE_SCHEM of getSchemas, comma-separated>;
//   COLUMNS <COLUMN_NAME:TYPE_NAME of getColumns for the table, comma-separated> (GetTables with
//     include_schema underneath);
//   with the two Basic URLs (design §3.1): BASIC <rows of q1 as a Statement over the first>,
//     BASIC_WRONG refused (the second, another principal's name with the token, cannot connect).
// Exits 1 with a message on the first failure.

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

public final class FlightSqlJdbc {
    private FlightSqlJdbc() {}

    /** The values of one column of a metadata result, which is closed. */
    private static List<String> strings(ResultSet rs, String column) throws SQLException {
        List<String> out = new ArrayList<>();
        try (rs) {
            while (rs.next()) {
                out.add(rs.getString(column));
            }
        }
        return out;
    }

    private static void print(String name, ResultSet rs) throws SQLException {
        System.out.println("QUERY " + name);
        ResultSetMetaData md = rs.getMetaData();
        int n = md.getColumnCount();
        for (int i = 1; i <= n; i++) {
            System.out.println("COL " + md.getColumnLabel(i) + "|" + md.getColumnType(i) + "|"
                + md.getPrecision(i) + "|" + md.getScale(i));
        }
        while (rs.next()) {
            StringBuilder row = new StringBuilder("ROW ");
            for (int i = 1; i <= n; i++) {
                if (i > 1) {
                    row.append('\t');
                }
                Object v = rs.getObject(i);
                if (v == null) {
                    row.append("\\N");
                } else if (v instanceof BigDecimal d) {
                    row.append(d.toPlainString());
                } else {
                    row.append(v);
                }
            }
            System.out.println(row);
        }
    }

    private static long count(Statement st, String table) throws SQLException {
        try (ResultSet rs = st.executeQuery("SELECT count(*) FROM " + table)) {
            if (!rs.next()) {
                throw new SQLException("count(*) returned no row");
            }
            return rs.getLong(1);
        }
    }

    private static final String[] TPCH_TABLES =
        {"part", "supplier", "partsupp", "customer", "orders", "lineitem", "nation", "region"};

    /** `sql` with each TPC-H table a CTE over its Parquet file, spliced into the query's own WITH. */
    static String tpchQuery(String sql, java.nio.file.Path dir) {
        StringBuilder ctes = new StringBuilder();
        for (String t : TPCH_TABLES) {
            if (ctes.length() > 0) {
                ctes.append(", ");
            }
            ctes.append(t).append(" AS (SELECT * FROM parquet.`")
                .append(dir.resolve(t + ".parquet")).append("`)");
        }
        String body = sql.strip();
        while (body.endsWith(";")) {
            body = body.substring(0, body.length() - 1).strip();
        }
        if (body.regionMatches(true, 0, "WITH", 0, 4)) {
            return "WITH " + ctes + ", " + body.substring(4).stripLeading();
        }
        return "WITH " + ctes + " " + body;
    }

    /** q1..q22 as Statements: each must run and read to its end; prints the row and column counts. */
    private static void tpch(String url, java.nio.file.Path queries, java.nio.file.Path data)
            throws Exception {
        try (Connection conn = DriverManager.getConnection(url)) {
            for (int n = 1; n <= 22; n++) {
                String text = java.nio.file.Files.readString(queries.resolve(String.format("q%02d.sql", n)));
                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery(tpchQuery(text, data))) {
                    int columns = rs.getMetaData().getColumnCount();
                    long rows = 0;
                    while (rs.next()) {
                        rows++;
                    }
                    System.out.println("TPCH q" + n + " " + rows + " " + columns);
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 2 && args[0].equals("dbeaver")) {
            navigator(args[1]);
            return;
        }
        if (args.length == 4 && args[0].equals("tpch")) {
            tpch(args[1], java.nio.file.Path.of(args[2]), java.nio.file.Path.of(args[3]));
            return;
        }
        if (args.length != 4 && args.length != 6) {
            System.err.println(
                "usage: FlightSqlJdbc <url> <q1> <q1 with ?> <date for ?> [<basic url> <wrong basic url>]");
            System.exit(2);
        }
        String url = args[0];
        try (Connection conn = DriverManager.getConnection(url)) {
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(args[1])) {
                print("statement", rs);
            }
            try (PreparedStatement ps = conn.prepareStatement(args[2])) {
                ps.setDate(1, java.sql.Date.valueOf(args[3]));
                try (ResultSet rs = ps.executeQuery()) {
                    print("prepared", rs);
                }
            }
            try (Statement st = conn.createStatement()) {
                int created = st.executeUpdate("CREATE TABLE jdbc_t (n INT) USING parquet");
                int inserted = st.executeUpdate("INSERT INTO jdbc_t VALUES (1), (2)");
                int prepared;
                try (PreparedStatement ps = conn.prepareStatement("INSERT INTO jdbc_t VALUES (?)")) {
                    ps.setInt(1, 3);
                    prepared = ps.executeUpdate();
                }
                System.out.println("UPDATE " + count(st, "jdbc_t"));
                System.out.println("COUNTS " + created + "," + inserted + "," + prepared);
            }
            DatabaseMetaData meta = conn.getMetaData();
            int tables = 0;
            try (ResultSet rs = meta.getTables(null, null, "jdbc_t", null)) {
                while (rs.next()) {
                    tables++;
                }
            }
            System.out.println("TABLES " + tables);
            List<String> types = new ArrayList<>();
            try (ResultSet rs = meta.getTypeInfo()) {
                while (rs.next()) {
                    types.add(rs.getString("TYPE_NAME"));
                }
            }
            System.out.println("TYPES " + String.join(",", types));
            System.out.println("CATALOGS " + String.join(",", strings(meta.getCatalogs(), "TABLE_CAT")));
            System.out.println("SCHEMAS " + String.join(",", strings(meta.getSchemas(), "TABLE_SCHEM")));
            List<String> columns = new ArrayList<>();
            try (ResultSet rs = meta.getColumns(null, null, "jdbc_t", null)) {
                while (rs.next()) {
                    columns.add(rs.getString("COLUMN_NAME") + ":" + rs.getString("TYPE_NAME"));
                }
            }
            System.out.println("COLUMNS " + String.join(",", columns));
        } catch (SQLException e) {
            System.err.println("JDBC failed: " + e);
            e.printStackTrace();
            System.exit(1);
        }
        if (args.length == 6) {
            basic(args[4], args[5], args[1]);
        }
    }

    /** Basic: `user=` and `password=` in the URL (the driver's handshake), then the wrong name. */
    private static void basic(String url, String wrong, String q1) {
        try (Connection conn = DriverManager.getConnection(url);
                Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery(q1)) {
            int rows = 0;
            while (rs.next()) {
                rows++;
            }
            System.out.println("BASIC " + rows);
        } catch (SQLException e) {
            System.err.println("JDBC failed: " + e);
            e.printStackTrace();
            System.exit(1);
        }
        try (Connection conn = DriverManager.getConnection(wrong);
                Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery("SELECT 1")) {
            System.err.println("JDBC failed: another principal's name with the token connected");
            System.exit(1);
        } catch (SQLException e) {
            System.out.println("BASIC_WRONG refused");
        }
    }

    /** DBeaver's `JDBCUtils.escapeWildCards`: `%` and `_` behind the driver's escape, if any. */
    private static String escape(String name, String esc) {
        if (esc == null || esc.isEmpty() || esc.equals(" ")) {
            return name;
        }
        return name.replace("%", esc + "%").replace("_", esc + "_");
    }

    /** Rows of a metadata call DBeaver tolerates failing ("UNSUPPORTED" when it does). */
    private static String rowsOrUnsupported(java.util.concurrent.Callable<ResultSet> call) throws Exception {
        try (ResultSet rs = call.call()) {
            int n = 0;
            while (rs.next()) {
                n++;
            }
            return Integer.toString(n);
        } catch (SQLFeatureNotSupportedException e) {
            return "UNSUPPORTED";
        }
    }

    /**
     * The calls DBeaver's generic JDBC model (`GenericDataSource`, `GenericMetaModel`, devel
     * 2026-12) makes to open a connection and expand the navigator down to a table, then the data
     * editor's first page: schema and table names go through `escapeWildCards` with the driver's
     * `getSearchStringEscape`, and the object patterns are `%`. Two databases `bi_a_b` and
     * `bi_axb` and two tables `t_1` and `tx1` tell an escaped name from a wildcard. Prints
     * ESCAPE, PRODUCT, CATALOGS, SCHEMAS, TABLE_TYPES, TABLES (of `bi_a_b`, sorted, with its view
     * `v_1`), TEMP_TABLES (the temporary view `tv_1`), COLUMNS
     * (of `bi_a_b.t_1`), PKS, FKS, INDEXES, FUNCTIONS, PROCEDURES, DATA (rows of the first page).
     */
    private static void navigator(String url) {
        try (Connection conn = DriverManager.getConnection(url)) {
            try (Statement st = conn.createStatement()) {
                for (String db : new String[] {"bi_a_b", "bi_axb"}) {
                    st.executeUpdate("CREATE DATABASE " + db);
                    st.executeUpdate("CREATE TABLE " + db + ".t_1 (id INT, name STRING) USING parquet");
                    st.executeUpdate("CREATE TABLE " + db + ".tx1 (id INT) USING parquet");
                }
                st.executeUpdate("INSERT INTO bi_a_b.t_1 VALUES (1, 'a'), (2, 'b'), (3, NULL)");
                st.executeUpdate("CREATE VIEW bi_a_b.v_1 AS SELECT id FROM bi_a_b.t_1");
                st.executeUpdate("CREATE TEMPORARY VIEW tv_1 AS SELECT 1 AS x");
            }
            DatabaseMetaData meta = conn.getMetaData();
            // JDBCDataSourceInfo reads these at connect, each in its own try.
            String esc = meta.getSearchStringEscape();
            System.out.println("ESCAPE " + esc);
            System.out.println("PRODUCT " + meta.getDatabaseProductName() + " " + meta.getDatabaseProductVersion()
                + " quote " + meta.getIdentifierQuoteString() + " read-only " + meta.isReadOnly()
                + " transactions " + meta.supportsTransactions());
            List<String> catalogs = strings(meta.getCatalogs(), "TABLE_CAT");
            System.out.println("CATALOGS " + String.join(",", catalogs));
            String cat = "spark_catalog";
            List<String> schemas = strings(meta.getSchemas(cat, null), "TABLE_SCHEM");
            schemas.sort(null);
            System.out.println("SCHEMAS " + String.join(",", schemas));
            System.out.println("TABLE_TYPES " + String.join(",", strings(meta.getTableTypes(), "TABLE_TYPE")));
            String schema = escape("bi_a_b", esc);
            List<String> tables = strings(meta.getTables(cat, schema, "%", null), "TABLE_NAME");
            tables.sort(null);
            System.out.println("TABLES " + String.join(",", tables));
            // The connection's temporary views, under the empty catalog and schema.
            List<String> temps = strings(meta.getTables("", "", "%", null), "TABLE_NAME");
            temps.sort(null);
            System.out.println("TEMP_TABLES " + String.join(",", temps));
            List<String> columns = new ArrayList<>();
            try (ResultSet rs = meta.getColumns(cat, schema, escape("t_1", esc), "%")) {
                while (rs.next()) {
                    columns.add(rs.getString("COLUMN_NAME") + ":" + rs.getString("TYPE_NAME") + ":"
                        + rs.getInt("DATA_TYPE"));
                }
            }
            System.out.println("COLUMNS " + String.join(",", columns));
            System.out.println("PKS " + rowsOrUnsupported(() -> meta.getPrimaryKeys(cat, "bi_a_b", "t_1")));
            System.out.println("FKS " + rowsOrUnsupported(() -> meta.getImportedKeys(cat, "bi_a_b", "t_1")));
            System.out.println("INDEXES "
                + rowsOrUnsupported(() -> meta.getIndexInfo(cat, "bi_a_b", "t_1", false, true)));
            System.out.println("FUNCTIONS " + rowsOrUnsupported(() -> meta.getFunctions(cat, schema, "%")));
            System.out.println("PROCEDURES " + rowsOrUnsupported(() -> meta.getProcedures(cat, schema, "%")));
            String q = meta.getIdentifierQuoteString();
            try (Statement st = conn.createStatement()) {
                st.setMaxRows(200);
                try (ResultSet rs = st.executeQuery(
                        "SELECT * FROM " + q + cat + q + "." + q + "bi_a_b" + q + "." + q + "t_1" + q)) {
                    int rows = 0;
                    while (rs.next()) {
                        rows++;
                    }
                    System.out.println("DATA " + rows);
                }
            }
        } catch (Exception e) {
            System.err.println("JDBC failed: " + e);
            e.printStackTrace();
            System.exit(1);
        }
    }
}
