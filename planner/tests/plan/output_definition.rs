//! What a plan writes down about the rows it returns.

use super::common::*;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{
    ArrayRef, Date32Array, Decimal64Array, Float32Array, Float64Array, Int32Array, Int64Array,
    StringArray, StringViewArray,
};
use insta::assert_snapshot;
use parquet_variant_compute::json_to_variant;
use planner::output_definition::{Error, ReturnedRows};
use planner::types::Type;
use rstest::rstest;
use std::sync::Arc;

#[rstest]
fn defines_a_filter_and_its_constants(mut testing_planner: TestingPlanner) {
    let plan = testing_planner
        .plan("SELECT name FROM example_table WHERE b > 20 AND name <> 'bob'")
        .unwrap();

    let definition = plan.define_output().unwrap();

    let (_, plan_output) = definition.module.split_once("verus! {").unwrap();
    assert_snapshot!(plan_output.trim(), @"
    /// How many tables the plan scans.
    pub open spec fn table_count() -> nat {
        1
    }

    /// What pivot knows about each row of a table, which is given by its number.
    pub open spec fn accepts_row(table: int, row: Row) -> bool {
        &&& table == 0 ==> {
            &&& row.len() == 4
            &&& is_null_or::<i32>(row, 1)
            &&& is_null_or::<&[u8]>(row, 3)
        }
    }

    /// What pivot knows about the types of the columns of a table.
    pub open spec fn accepts_table_types(table: int, types: Seq<Type>) -> bool {
        &&& table == 0 ==> {
            &&& types.len() == 4
            &&& types[1] == Type::Int32
            &&& types[3] == Type::Utf8
        }
    }

    /// What pivot knows about the constants of the query.
    pub open spec fn accepts_constants(constants: Row) -> bool {
        &&& constants.len() == 2
        &&& is_null_or::<i32>(constants, 0)
        &&& constants[0] != Value::Null
        &&& is_null_or::<&[u8]>(constants, 1)
        &&& constants[1] != Value::Null
    }

    /// What pivot knows about the types of the constants.
    pub open spec fn accepts_constant_types(types: Seq<Type>) -> bool {
        &&& types.len() == 2
        &&& types[0] == Type::Int32
        &&& types[1] == Type::Utf8
    }

    /// What pivot knows about the functions that the query calls.
    pub open spec fn accepts_functions(functions: Seq<PivotFunction>) -> bool {
        &&& functions.len() == 0
    }

    /// The rows that the plan returns, in any order.
    pub open spec fn plan_output(
        tables: Seq<Rows>,
        constants: Row,
        functions: Seq<PivotFunction>,
    ) -> Rows {
        project(
            filter(
                project(
                    tables[0],
                    seq![
                        Expression::Column(1),
                        Expression::Column(3),
                    ],
                ),
                seq![
                    Expression::Compare {
                        left: Box::new(Expression::Column(0)),
                        compare_type: CompareType::Greater,
                        right: Box::new(Expression::Constant(constants[0])),
                    },
                    Expression::Compare {
                        left: Box::new(Expression::Column(1)),
                        compare_type: CompareType::NotEqual,
                        right: Box::new(Expression::Constant(constants[1])),
                    },
                ],
            ),
            seq![
                Expression::Column(1),
            ],
        )
    }

    } // verus!
    ");
    let constants = &definition.constants;
    assert_eq!(constants.len(), 2);
    let integer = constants[0].clone().into_inner();
    assert_eq!(integer.as_primitive::<Int32Type>().value(0), 20);
    let text = constants[1].clone().into_inner();
    assert_eq!(text.as_string_view().value(0), "bob");
}

#[rstest]
fn defines_conditions_by_what_they_are_short_for(mut testing_planner: TestingPlanner) {
    let mut define_output = |condition: &str| {
        let sql = format!("SELECT a FROM example_table WHERE {condition}");
        let definition = testing_planner.plan(&sql).unwrap().define_output().unwrap();
        let (_, output) = definition.module.split_once("fn plan_output").unwrap();
        output.split_whitespace().collect::<String>()
    };

    let between = define_output("a IS NULL OR a BETWEEN 1 AND 5");
    let in_list = define_output("a IN (1, 20, 300)");
    let is_not_null = define_output("a IS NOT NULL");

    let column = "Expression::Column(0)";
    let compare_with = |compare_type: &str, constant: usize| {
        format!(
            "Expression::Compare{{left:Box::new({column}),\
             compare_type:CompareType::{compare_type},\
             right:Box::new(Expression::Constant(constants[{constant}])),}},"
        )
    };
    let is_null = format!("Expression::IsNull(Box::new({column}))");
    let bounds = compare_with("GreaterEqual", 0) + &compare_with("LessEqual", 1);
    let either = format!("Expression::Or(seq![{is_null},Expression::And(seq![{bounds}]),])");
    assert!(between.contains(&either));
    let matches: String = (0..3).map(|i| compare_with("Equal", i)).collect();
    assert!(in_list.contains(&format!("Expression::Or(seq![{matches}])")));
    assert!(is_not_null.contains(&format!("Expression::Not(Box::new({is_null}))")));
}

#[rstest]
fn defines_groups_and_their_counts(mut testing_planner: TestingPlanner) {
    let sql = "SELECT b, count(*), count(a) FROM example_table GROUP BY b";

    let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();

    let output: String = definition.module.split_whitespace().collect();
    let groups = "seq![Expression::Column(0),]";
    let functions = "seq![AggregateFunction::CountStar,\
         AggregateFunction::Count(Expression::Column(1)),]";
    assert!(output.contains("aggregate(project(tables[0],"));
    assert!(output.contains(&format!("{groups},{functions},)")));
}

#[rstest]
fn defines_values_of_every_type(mut testing_planner: TestingPlanner) {
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![0.5]));
    let decimals = Decimal64Array::from(vec![150]).with_precision_and_scale(10, 2);
    let decimals: ArrayRef = Arc::new(decimals.unwrap());
    let dates: ArrayRef = Arc::new(Date32Array::from(vec![1]));
    let decimal = Type::Decimal {
        precision: 10,
        scale: 2,
    };
    let columns = [
        ("ratio", Type::Float64, floats),
        ("price", decimal, decimals),
        ("day", Type::Date, dates),
    ];
    testing_planner.add_table("orders", &columns);
    let sql = "SELECT day, max(ratio), sum(price) FROM orders WHERE price > 1.25 GROUP BY day";

    let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();

    let output: String = definition.module.split_whitespace().collect();
    assert!(output.contains("usesql_semantics::pipeline::column_value::Decimal;"));
    assert!(output.contains("is_null_or::<f64>(row,0)"));
    assert!(output.contains("is_null_or::<Decimal>(row,1)&&&has_scale(row,1,2)"));
    assert!(output.contains("is_null_or::<Days>(row,2)"));
    assert!(output.contains("has_scale(constants,0,2)&&&constants[0]!=Value::Null"));
    assert!(output.contains("AggregateFunction::SumOfDecimals{argument:Expression::Column("));
    assert!(output.contains("),scale:2,},]"));
}

#[rstest]
fn knows_the_type_of_an_interval(mut testing_planner: TestingPlanner) {
    let sql = "SELECT b, INTERVAL '2 days' FROM example_table";

    let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();

    let output: String = definition.module.split_whitespace().collect();
    assert!(output.contains("is_null_or::<Interval>(constants,0)"));
    assert!(output.contains("types[0]==Type::Interval"));
}

#[rstest]
fn takes_functions_that_are_not_spelled_out_as_arguments(mut testing_planner: TestingPlanner) {
    let documents: ArrayRef = Arc::new(StringArray::from(vec![r#"{"port": 80}"#]));
    let documents: ArrayRef = Arc::new(json_to_variant(&documents).unwrap().into_inner());
    let hosts: ArrayRef = Arc::new(StringViewArray::from(vec!["a.com"]));
    let columns = [
        ("host", Type::Utf8, hosts),
        ("document", Type::Variant, documents),
    ];
    testing_planner.add_table("logs", &columns);
    let sql = "SELECT upper(regexp_extract(host, '[a-z]+')), (document->'port')::INTEGER FROM logs";

    let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();

    let output: String = definition.module.split_whitespace().collect();
    let call = |function: usize, argument: &str| {
        format!("Expression::Call{{function:functions[{function}],arguments:seq![{argument},],}}")
    };
    let extracted = call(0, "Expression::Column(0)");
    assert!(output.contains(&call(1, &extracted)));
    assert!(output.contains("functions.len()==2"));
    for function in 0..2 {
        assert!(output.contains(&format!("&&&only_returns::<&[u8]>(functions[{function}])")));
        assert!(output.contains(&format!(
            "functions[{function}].argument_types()[0]==Type::Utf8\
             &&&functions[{function}].result_type()==Type::Utf8"
        )));
    }
}

#[rstest]
fn defines_what_is_read_of_a_variant(mut testing_planner: TestingPlanner) {
    let documents: ArrayRef = Arc::new(StringArray::from(vec![r#"{"it's": {"port": 80}}"#]));
    let documents: ArrayRef = Arc::new(json_to_variant(&documents).unwrap().into_inner());
    testing_planner.add_table("logs", &[("document", Type::Variant, documents)]);
    let mut define_output = |columns: &str| {
        let sql = format!("SELECT {columns} FROM logs");
        let definition = testing_planner.plan(&sql).unwrap().define_output().unwrap();
        definition.module.split_whitespace().collect::<String>()
    };

    let one_path = define_output("(document->'it''s'->'port')::INTEGER");
    let both_paths = define_output("(document->'it''s'->'port')::INTEGER, document->'it''s'");

    let read = |path: &str, as_type: &str| {
        format!(
            "Expression::ValueAtPath{{variant:Box::new(Expression::Column(0)),\
             path:seq![{path}],as_type:{as_type},}}"
        )
    };
    assert!(one_path.contains(&read(r#""it's"@,"port"@,"#, "None")));
    assert!(one_path.contains(&read("", "Some(Type::Int32)")));
    assert!(one_path.contains("types[0]==Type::Variant"));
    // What both have in common is read once.
    assert!(both_paths.contains(&read(r#""it's"@,"#, "None")));
    assert!(both_paths.contains(&read(r#""port"@,"#, "Some(Type::Int32)")));
}

#[rstest]
fn defines_an_average_as_a_division(mut testing_planner: TestingPlanner) {
    let sql = "SELECT avg(a) FROM example_table";

    let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();

    let output: String = definition.module.split_whitespace().collect();
    assert!(output.contains(
        "seq![AggregateFunction::Sum(Expression::Column(0)),\
         AggregateFunction::Count(Expression::Column(0)),]"
    ));
    assert!(output.contains("operator:ArithmeticOperator::Divide"));
    assert!(definition.functions.is_empty());
}

#[rstest]
fn spells_out_calculations_and_searches(mut testing_planner: TestingPlanner) {
    let mut define_output = |expression: &str| {
        let sql = format!("SELECT {expression} FROM example_table");
        let definition = testing_planner.plan(&sql).unwrap().define_output().unwrap();
        assert!(definition.functions.is_empty(), "{expression}");
        let (_, output) = definition.module.split_once("fn plan_output").unwrap();
        output.split_whitespace().collect::<String>()
    };

    let sum = define_output("a + b");
    let ratio = define_output("a / b");
    let case = define_output("CASE WHEN a > 1 THEN a ELSE b END");
    let not_like = define_output("name NOT LIKE '%a_b%'");
    let contains = define_output("contains(name, 'b')");

    assert!(sum.contains("operator:ArithmeticOperator::Add"));
    assert!(sum.contains("smallest:i32::MINasint,largest:i32::MAXasint"));
    assert!(ratio.contains("operator:ArithmeticOperator::Divide"));
    assert!(ratio.contains("Expression::Cast{input:Box::new(Expression::Column("));
    assert!(ratio.contains("target:NumberType::Double,}"));
    assert!(case.contains("Expression::Case{conditions:seq![Expression::Compare{"));
    assert!(not_like.contains("Expression::Not(Box::new(Expression::Like{text:"));
    assert!(contains.contains("place:TextPlace::Anywhere,searched:"));
}

#[rstest]
fn spells_out_casts_and_rounding(mut testing_planner: TestingPlanner) {
    let decimals = Decimal64Array::from(vec![15]).with_precision_and_scale(15, 4);
    let decimal = Type::Decimal {
        precision: 15,
        scale: 4,
    };
    let columns = [
        (
            "r",
            Type::Float32,
            Arc::new(Float32Array::from(vec![0.5])) as ArrayRef,
        ),
        ("x", Type::Float64, Arc::new(Float64Array::from(vec![0.5]))),
        ("d", decimal, Arc::new(decimals.unwrap())),
    ];
    testing_planner.add_table("numbers", &columns);
    let mut define_output = |expression: &str| {
        let sql = format!("SELECT {expression} FROM numbers");
        let definition = testing_planner.plan(&sql).unwrap().define_output().unwrap();
        let (_, output) = definition.module.split_once("fn plan_output").unwrap();
        output.split_whitespace().collect::<String>()
    };

    let remainder = define_output("r % r");
    let integer = define_output("CAST(x AS BIGINT)");
    let hundreds = define_output("round(d, -2)");
    let floor = define_output("floor(r)");
    let too_many_places = define_output("round(x, 23)");

    let real = "operator:ArithmeticOperator::Remainder,right:Box::new(Expression::Column(0)),\
                result:NumberType::Real,";
    assert!(remainder.contains(real));
    assert!(integer.contains(
        "Expression::Cast{input:Box::new(Expression::Column(0)),target:NumberType::Integer{\
         smallest:i64::MINasint,"
    ));
    assert!(hundreds.contains("places:-2,result:NumberType::Decimal{precision:"));
    assert!(floor.contains(
        "Expression::Floor{input:Box::new(Expression::Column(0)),result:NumberType::Real,}"
    ));
    assert!(too_many_places.contains("Expression::Call{"));
}

#[rstest]
fn defines_a_scan_that_reads_no_column(mut testing_planner: TestingPlanner) {
    let sql = "SELECT count(*) FROM example_table";

    let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();

    let output: String = definition.module.split_whitespace().collect();
    assert!(output.contains("project(tables[0],seq![Expression::Constant(Value::Null),],)"));
}

#[rstest]
fn takes_the_width_of_a_time_bucket_as_a_constant(mut testing_planner: TestingPlanner) {
    let time = Arc::new(Int64Array::from(vec![0]));
    testing_planner.add_table("events", &[("time", Type::Timestamp, time)]);
    let mut define = |width: &str| {
        let sql = format!("SELECT time_bucket(INTERVAL '{width}', time) FROM events");
        testing_planner.plan(&sql).unwrap().define_output()
    };

    let minutes = define("5 minutes").unwrap();
    let hours = define("3 hours").unwrap();

    let width = hours.constants[0].clone().into_inner();
    assert_eq!(minutes.module, hours.module);
    assert_eq!(width.as_primitive::<Int64Type>().value(0), 10_800_000_000);
}

#[rstest]
fn defines_an_order_and_any_page_of_it(mut testing_planner: TestingPlanner) {
    let mut define = |page: &str| {
        let sql = format!(
            "SELECT b FROM example_table GROUP BY b ORDER BY count(*) DESC, b NULLS FIRST {page}"
        );
        testing_planner.plan(&sql).unwrap().define_output().unwrap()
    };

    let all_rows = define("");
    let first_page = define("LIMIT 10");
    let all_but_two = define("OFFSET 2");
    let third_page = define("LIMIT 20 OFFSET 40");

    let output: String = all_rows.module.split_whitespace().collect();
    let by_count = "SortKey{expression:Expression::Column(1),is_descending:true,\
         has_nulls_first:false,}";
    let by_b = "SortKey{expression:Expression::Column(0),is_descending:false,\
         has_nulls_first:true,}";
    assert!(output.contains("->Answers{project_in_order(sort(project(aggregate("));
    assert!(output.contains(&format!("seq![{by_count},{by_b},]")));
    assert_eq!(all_rows.returned_rows, ReturnedRows::Answers);
    assert_eq!(first_page.returned_rows, ReturnedRows::Answers);
    assert_ne!(first_page.module, all_rows.module);
    assert!(all_but_two.module.contains("skip("));
    assert_eq!(first_page.module, third_page.module);
    let page = third_page.constants.iter().map(|constant| {
        let constant = constant.clone().into_inner();
        constant.as_primitive::<Int64Type>().value(0)
    });
    assert_eq!(page.collect::<Vec<_>>(), [20, 40]);
}

#[rstest]
fn defines_a_join_as_the_pairs_that_pass_its_conditions(mut testing_planner: TestingPlanner) {
    let sql = "SELECT l.b, r.name FROM example_table l
        JOIN example_table r ON l.a = r.a AND l.b = r.b WHERE r.a > 1";

    let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();

    let output: String = definition.module.split_whitespace().collect();
    let compare = |left: usize, right: usize| {
        format!(
            "Expression::Compare{{left:Box::new(Expression::Column({left})),\
             compare_type:CompareType::Equal,right:Box::new(Expression::Column({right})),}}"
        )
    };
    assert!(output.contains("project(filter(product("));
    assert!(output.contains(&format!("seq![{},{},]", compare(0, 3), compare(1, 4))));
    assert_eq!(definition.tables.len(), 2);
}

#[rstest]
fn only_the_constants_differ_between_two_values(mut testing_planner: TestingPlanner) {
    let mut define = |sql: &str| testing_planner.plan(sql).unwrap().define_output().unwrap();

    let one = define("SELECT * FROM example_table WHERE b = 20");
    let two = define("SELECT * FROM example_table WHERE b = 50");
    let other_column = define("SELECT * FROM example_table WHERE a = 20");
    let other_comparison = define("SELECT * FROM example_table WHERE b >= 20");

    assert_eq!(one.module, two.module);
    assert_ne!(one.module, other_column.module);
    assert_ne!(one.module, other_comparison.module);
}

#[rstest]
fn goes_on_with_one_of_several_right_outputs(mut testing_planner: TestingPlanner) {
    let ratios: ArrayRef = Arc::new(Float64Array::from(vec![0.5]));
    let columns = [
        ("ratio", Type::Float64, ratios.clone()),
        ("x", Type::Float64, ratios),
    ];
    testing_planner.add_table("ratios", &columns);
    let mut define_output = |sql: &str| {
        let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();
        let (_, output) = definition.module.split_once("fn plan_").unwrap();
        output.split_whitespace().collect::<String>()
    };

    let average = define_output("SELECT avg(ratio) FROM ratios");
    let ordered =
        define_output("SELECT x, sum(ratio) AS s FROM ratios GROUP BY x % 2, x ORDER BY s");
    let limit = "SELECT a FROM example_table ORDER BY b LIMIT 2";
    let limit_in_subquery = define_output(&format!("SELECT count(*) FROM ({limit}) GROUP BY a"));

    assert!(average.starts_with("outputs("));
    assert!(
        average.contains("PossibleRows{|output:Rows|holds_for_one_of(aggregate_to_any(project(")
    );
    assert!(average.contains("AggregateFunction::SumOfFloats("));
    assert!(average.contains(",),|rows_0:Rows|output==project("));
    assert!(ordered.starts_with("answers("));
    assert!(ordered.contains("->Answers{|output:Seq<Row>|holds_for_one_of("));
    assert!(ordered.contains("sort("));
    assert!(limit_in_subquery.contains(",),|rows_0:Seq<Row>|output=="));
    assert!(limit_in_subquery.contains("rows_0.to_multiset()"));
}

#[rstest]
fn defines_operators_that_put_rows_together(mut testing_planner: TestingPlanner) {
    let mut define_output = |sql: &str| {
        let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();
        let (_, output) = definition.module.split_once("fn plan_output").unwrap();
        output.split_whitespace().collect::<String>()
    };

    let union = define_output("SELECT a FROM example_table UNION ALL SELECT b FROM example_table");
    let unnest = define_output("SELECT unnest([a, b]) FROM example_table");
    let shared = define_output(
        "WITH counts AS MATERIALIZED (SELECT b, count(*) FROM example_table GROUP BY b)
        SELECT * FROM counts UNION ALL SELECT * FROM counts",
    );

    assert!(union.contains("union_all(project(project(tables[0],"));
    assert!(union.contains("project(project(tables[1],"));
    assert!(unnest.contains("seq![seq![Expression::Column("));
    assert!(shared.contains("->Rows{{letrows_0="));
    assert!(shared.contains("union_all(project(rows_0,"));
    assert_eq!(shared.matches("tables[").count(), 1);
}

#[rstest]
fn defines_rows_that_are_written_in_the_query(mut testing_planner: TestingPlanner) {
    let mut define_output = |sql: &str| {
        let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();
        let (_, output) = definition.module.split_once("fn plan_output").unwrap();
        output.split_whitespace().collect::<String>()
    };

    let values = define_output("SELECT * FROM (VALUES (10, 20), (30, NULL))");
    let long_list = define_output("SELECT a FROM example_table WHERE b IN (1, 2, 3, 4, 50)");
    let other_list = define_output("SELECT a FROM example_table WHERE b IN (6, 7, 8, 9, 90)");
    let no_table = define_output("SELECT unnest([10, 20])");

    assert!(values.contains(
        "list_rows(seq![\
        seq![Expression::Constant(constants[0]),Expression::Constant(constants[1]),],\
        seq![Expression::Constant(constants[2]),Expression::Constant(Value::Null),],],)"
    ));
    assert!(long_list.contains("semi_join("));
    assert!(long_list.contains("list_rows(seq![seq![Expression::Constant(constants[0]),],"));
    assert!(long_list.contains("seq![Expression::Constant(constants[4]),],],)"));
    assert_eq!(long_list, other_list);
    assert!(
        no_table.contains("unnest(list_rows(seq![seq![Expression::Constant(Value::Null),],],)")
    );
}

#[rstest]
fn accepts_any_row_if_there_is_no_table(mut testing_planner: TestingPlanner) {
    let definition = testing_planner.plan("SELECT 1").unwrap().define_output();

    let output: String = definition.unwrap().module.split_whitespace().collect();
    assert!(output.contains("accepts_row(table:int,row:Row)->bool{true}"));
    assert!(output.contains("accepts_table_types(table:int,types:Seq<Type>)->bool{true}"));
}

#[rstest]
#[case("l.a, r.b FROM l LEFT JOIN r ON l.a = r.a", "left_join(")]
#[case("l.a, r.b FROM l RIGHT JOIN r ON l.a = r.a", "left_join(")]
#[case("l.a FROM l SEMI JOIN r ON l.a = r.a", "semi_join(")]
#[case("l.a FROM l ANTI JOIN r ON l.a = r.a", "anti_join(")]
#[case("l.a, l.a IN (SELECT a FROM r) FROM l", "mark_join(")]
#[case("l.a, r.a FROM l JOIN r ON l.a < r.a", "CompareType::Less")]
fn defines_each_kind_of_join(
    mut testing_planner: TestingPlanner,
    #[case] query: &str,
    #[case] join: &str,
) {
    let numbers: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let columns = [
        ("a", Type::Int64, numbers.clone()),
        ("b", Type::Int64, numbers),
    ];
    testing_planner.add_table("l", &columns);
    testing_planner.add_table("r", &columns);

    let plan = testing_planner.plan(&format!("SELECT {query}")).unwrap();
    let definition = plan.define_output().unwrap();

    assert!(definition.module.contains(join), "{}", definition.module);
}

#[rstest]
fn numbers_the_columns_of_conditions_on_both_sides(mut testing_planner: TestingPlanner) {
    let numbers: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let columns = ["a", "b", "c"].map(|name| (name, Type::Int64, numbers.clone()));
    testing_planner.add_table("l", &columns);
    testing_planner.add_table("r", &columns);
    let sql = "SELECT l.a, r.c FROM l JOIN r ON l.a = r.a AND (l.b < r.b OR l.b > r.c)";

    let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();

    // The columns of `r` come first, and then `a` and `b` of `l`.
    let output: String = definition.module.split_whitespace().collect();
    assert!(output.contains(
        "left:Box::new(Expression::Column(4)),compare_type:CompareType::Less,\
        right:Box::new(Expression::Column(1)),"
    ));
    assert!(output.contains(
        "left:Box::new(Expression::Column(4)),compare_type:CompareType::Greater,\
        right:Box::new(Expression::Column(2)),"
    ));
}

#[rstest]
fn defines_window_functions(mut testing_planner: TestingPlanner) {
    let sql = "SELECT a, lag(b, 2) OVER latest, sum(a) OVER latest FROM example_table
        WINDOW latest AS (PARTITION BY b ORDER BY a DESC NULLS LAST)
        QUALIFY row_number() OVER latest <= 3";

    let definition = testing_planner.plan(sql).unwrap().define_output().unwrap();

    let output: String = definition.module.split_whitespace().collect();
    assert!(output.contains("PossibleRows{|output:Rows|holds_for_one_of(window(project("));
    assert!(output.contains("is_descending:true,has_nulls_first:false,"));
    assert!(output.contains("WindowFunction::RowNumber,"));
    assert!(output.contains("WindowFunction::Lag{argument:Expression::Column("));
    assert!(output.contains("WindowFunction::Running{function:AggregateFunction::Sum("));
    assert!(output.contains("includes_ties:true,"));
    assert!(output.contains("filter(rows_0,seq![Expression::Compare{"));
}

#[rstest]
fn defines_columns_that_are_read_late_as_read_by_the_scan(mut testing_planner: TestingPlanner) {
    let sql = "SELECT * FROM example_table WHERE a > 1 ORDER BY b LIMIT 2";
    let plan = testing_planner.plan(sql).unwrap();

    let definition = plan.define_output().unwrap();

    let output: String = definition.module.split_whitespace().collect();
    assert!(plan.to_string().contains("Materialize("));
    assert_eq!(definition.tables.len(), 1);
    // `a` and `b` for the filter and the sort, and then all columns of the result.
    assert!(output.contains(
        "project(tables[0],seq![Expression::Column(0),Expression::Column(1),\
        Expression::Column(0),Expression::Column(1),"
    ));
}

#[rstest]
fn takes_the_arguments_of_a_function_as_the_first_constants(mut testing_planner: TestingPlanner) {
    let sql = "SELECT name FROM example_table WHERE name <> 'bob' AND b > ? AND b < $2 + 1";
    let plan = testing_planner.plan_function(sql, &["BIGINT", "INTEGER"]);

    let definition = plan.unwrap().define_output().unwrap();

    assert_eq!(definition.parameter_types, [Type::Int64, Type::Int32]);
    let module: String = definition.module.split_whitespace().collect();
    assert!(module.contains("types[0]==Type::Int64&&&types[1]==Type::Int32&&&types[2]=="));
    assert!(module.contains("right:Box::new(Expression::Constant(constants[0]))"));
    // An argument can be NULL, but a constant of the query is not.
    assert!(!module.contains("constants[1]!=Value::Null"));
    assert!(module.contains("constants[2]!=Value::Null"));
    let conditions = definition.tables[0].conditions.iter();
    let conditions: Vec<String> = conditions.map(ToString::to_string).collect();
    assert_eq!(
        conditions,
        [
            "cast(#1:Int32 as Int64) > $1:Int64 -> Boolean",
            "#1:Int32 < ($2:Int32 + 1:Int32) -> Boolean",
            "#3:Utf8 <> bob:Utf8View -> Boolean"
        ]
    );
}

#[rstest]
fn defines_a_function_the_same_while_its_table_grows(mut testing_planner: TestingPlanner) {
    let mut define = |row_count: i32| {
        let column: ArrayRef = Arc::new(Int32Array::from_iter_values(0..row_count));
        testing_planner.add_table("growing", &[("id", Type::Int32, column)]);
        let sql = "SELECT count(*) FROM growing JOIN example_table ON id = a WHERE b = ?";
        let plan = testing_planner.plan_function(sql, &["INTEGER"]).unwrap();
        plan.define_output().unwrap().module
    };

    let of_a_small_table = define(1);
    let of_a_large_table = define(100_000);

    assert_eq!(of_a_small_table, of_a_large_table);
}

#[rstest]
#[case(
    "SELECT a FROM example_table WHERE a = ? AND b = ?",
    "has 2 parameters"
)]
#[case("SELECT a FROM example_table", "has 0 parameters")]
#[case("SELECT a FROM example_table WHERE a = $a", "and not as $a")]
#[case("SELECT a FROM example_table WHERE a = $2", "parameter 2 has no type")]
#[case("DELETE FROM example_table WHERE a = ?", "only a SELECT")]
#[case(
    "SELECT a FROM example_table WHERE a = ? AND CAST(now() AS DATE) > '2020-01-01'",
    "cannot call now()"
)]
fn refuses_a_function_whose_sql_does_not_fit(
    mut testing_planner: TestingPlanner,
    #[case] sql: &str,
    #[case] reason: &str,
) {
    let error = testing_planner
        .plan_function(sql, &["INTEGER"])
        .unwrap_err();

    assert!(error.to_string().contains(reason), "{error}");
}

#[rstest]
fn refuses_what_has_no_definition(mut testing_planner: TestingPlanner) {
    let mut define = |sql: &str| testing_planner.plan(sql).unwrap().define_output();

    let table_function = define("SELECT * FROM generate_series(1, 10)");

    assert!(matches!(table_function, Err(Error::UndefinedOperator(_))));
}
