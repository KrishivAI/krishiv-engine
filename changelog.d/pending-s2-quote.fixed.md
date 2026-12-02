Names are backtick-quoted by one rule per Spark version. Under the 3.5 profile, `schema_of_json` and the Connect
`json_to_ddl` leave a name such as `1a` bare, as Spark 3.5 does; 4.x quotes it. Table commands double a backtick
inside a name.
