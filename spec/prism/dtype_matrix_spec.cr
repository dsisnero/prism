require "../spec_helper"

include Prism::DSL

# The expression dtype matrix.
#
# For every expression node, the dtype it *declares* from a schema has to be the
# dtype its evaluation actually produces, across the operand families Prism can
# hold. When a node cannot run on an operand it must refuse in `dtype` — before
# any data is read — with a `DtypeError` that names the column, so a plan can
# never be typed with a column `eval` could not produce.
#
# Every fixture is three rows with a null in the middle, so a node that mishandles
# the validity bitmap, or a null-only operand, fails here as well as a dtype
# disagreement. `SpecDtypes.expression_columns` is the operand table: the IO
# fixture plus the layouts no writer round-trips.
#
# The contract is checked mechanically: a declaration that evaluation contradicts
# fails, and so does a refusal that does not name the operand. The only escapes
# are the deliberate narrowings listed in `DTYPE_MATRIX_NARROWINGS`, so widening
# one is an edit to that list rather than a silent change.

alias DtypeMatrixCase = Tuple(String, Prism::Expr, Prism::DataFrame)
alias DtypeMatrixUnary = Proc(Prism::Expr, Prism::Expr)
alias DtypeMatrixBinary = Proc(Prism::Expr, Prism::Expr, Prism::Expr)

DTYPE_MATRIX_NUMERIC = %w[i8 i16 i32 i64 u8 u16 u32 u64 f32 f64]
DTYPE_MATRIX_STRINGS = %w[
  utf8 utf8_view large_utf8 binary large_binary binary_view fixed_binary dict
]
DTYPE_MATRIX_TEMPORAL = %w[
  date32 date64 time32 time64 timestamp timestamp_tz duration
  interval_ym interval_day_time interval_month_day_nano
]

DTYPE_MATRIX_CAST_TARGETS = {
  "int64"      => Arrow::DataType.int64,
  "float64"    => Arrow::DataType.float64,
  "utf8"       => Arrow::DataType.utf8,
  "large_utf8" => Arrow::DataType.large_utf8,
  "boolean"    => Arrow::DataType.boolean,
  "date32"     => Arrow::DataType.date32,
  "timestamp"  => Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond),
  "decimal128" => Arrow::DataType.decimal128(10, 2),
  "binary"     => Arrow::DataType.binary,
  "null"       => Arrow::DataType.null,
}

# Nodes that refuse a dtype whose kernel happens to work. Refusing is the
# deliberate choice: `neg` of an interval has no meaning in Prism's surface yet,
# and `str_length` is documented as a *string* operation (the bytes of a value),
# so a list's element count must not come out of it. Each label is asserted by
# the unary example below, which is why adding or removing one is a visible edit.
DTYPE_MATRIX_NARROWINGS = [
  "neg interval_ym",
  "neg interval_day_time",
  "neg interval_month_day_nano",
  "str_length list",
  "str_length large_list",
  "str_length fixed_list",
  "str_length map",
]

private def dtype_matrix_columns : Array(Tuple(String, Arrow::ArrayBase))
  SpecDtypes.expression_columns
end

private def dtype_matrix_frames : Hash(String, Prism::DataFrame)
  dtype_matrix_columns.to_h do |(name, array)|
    {name, Prism.from_columns({name => array})}
  end
end

private def dtype_matrix_pair_frame(
  columns : Hash(String, Arrow::ArrayBase),
  left : String,
  right : String,
) : Prism::DataFrame
  Prism.from_columns({left => columns[left], right => columns[right]})
end

# The dtype `expr` actually produces over `frame`, unwrapping the length-1
# scalar a literal or an aggregate answers with.
private def dtype_matrix_produced(expr : Prism::Expr, frame : Prism::DataFrame) : Arrow::DataType
  context = Prism::EvalContext.new(frame.to_arrow)
  case datum = context.evaluate(expr)
  when Arrow::ArrayBase
    datum.data_type
  else
    datum.array.as(Arrow::ArrayBase).data_type
  end
end

# Asserts the contract for one case and returns its label when the node is a
# *narrowing*: `dtype` refuses although evaluation would have succeeded.
private def dtype_matrix_check(label : String, expr : Prism::Expr, frame : Prism::DataFrame) : String?
  begin
    declared = expr.dtype(frame.to_arrow.schema)
  rescue error : Prism::DtypeError
    dtype_matrix_assert_names(error, expr)
    begin
      dtype_matrix_produced(expr, frame)
      return label
    rescue
      return nil
    end
  end

  begin
    produced = dtype_matrix_produced(expr, frame)
  rescue error
    fail "#{label}: dtype declared #{declared} but evaluation raised #{error.class}: #{error.message}"
  end

  produced.should eq(declared), label
  nil
end

# Principle 6: a refusal has to name what the user wrote.
private def dtype_matrix_assert_names(error : Prism::DtypeError, expr : Prism::Expr) : Nil
  columns = expr.columns
  return if columns.empty?

  message = error.message.to_s
  columns.any? { |name| message.includes?(name) }.should be_true,
    "#{expr.key}: #{error.message} does not name #{columns.join(" or ")}"
end

private def dtype_matrix_narrowings(cases : Array(DtypeMatrixCase)) : Array(String)
  cases.compact_map { |(label, expr, frame)| dtype_matrix_check(label, expr, frame) }.sort!
end

private def dtype_matrix_unary_builders : Array(Tuple(String, DtypeMatrixUnary))
  [
    {"col", ->(operand : Prism::Expr) : Prism::Expr { operand }},
    {"alias", ->(operand : Prism::Expr) : Prism::Expr { operand.alias("out") }},
    {"shift(1)", ->(operand : Prism::Expr) : Prism::Expr { operand.shift(1) }},
    {"shift(0)", ->(operand : Prism::Expr) : Prism::Expr { operand.shift(0) }},
    {"shift(-1)", ->(operand : Prism::Expr) : Prism::Expr { operand.shift(-1) }},
    {"fill_null(nil)", ->(operand : Prism::Expr) : Prism::Expr { operand.fill_null(nil) }},
    {"neg", ->(operand : Prism::Expr) : Prism::Expr { -operand }},
    {"not", ->(operand : Prism::Expr) : Prism::Expr { operand.not }},
    {"is_null", ->(operand : Prism::Expr) : Prism::Expr { operand.is_null }},
    {"is_not_null", ->(operand : Prism::Expr) : Prism::Expr { operand.is_not_null }},
    {"rank", ->(operand : Prism::Expr) : Prism::Expr { operand.rank }},
    {"rank(desc)", ->(operand : Prism::Expr) : Prism::Expr { operand.rank(descending: true) }},
    {"str_length", ->(operand : Prism::Expr) : Prism::Expr { operand.str_length }},
    {"str_contains", ->(operand : Prism::Expr) : Prism::Expr { operand.str_contains("a") }},
    {"str_starts_with", ->(operand : Prism::Expr) : Prism::Expr { operand.str_starts_with("a") }},
    {"str_ends_with", ->(operand : Prism::Expr) : Prism::Expr { operand.str_ends_with("a") }},
    {"str_to_uppercase", ->(operand : Prism::Expr) : Prism::Expr { operand.str_to_uppercase }},
    {"str_to_lowercase", ->(operand : Prism::Expr) : Prism::Expr { operand.str_to_lowercase }},
    {"str_trim", ->(operand : Prism::Expr) : Prism::Expr { operand.str_trim }},
    {"str_trim_start", ->(operand : Prism::Expr) : Prism::Expr { operand.str_trim_start }},
    {"str_trim_end", ->(operand : Prism::Expr) : Prism::Expr { operand.str_trim_end }},
    {"matches", ->(operand : Prism::Expr) : Prism::Expr { operand.matches("a") }},
    {"str_slice(0,1)", ->(operand : Prism::Expr) : Prism::Expr { operand.str_slice(0, 1) }},
    {"str_slice(1)", ->(operand : Prism::Expr) : Prism::Expr { operand.str_slice(1) }},
    {"str_slice(-1)", ->(operand : Prism::Expr) : Prism::Expr { operand.str_slice(-1) }},
    {"year", ->(operand : Prism::Expr) : Prism::Expr { operand.year }},
    {"quarter", ->(operand : Prism::Expr) : Prism::Expr { operand.quarter }},
    {"month", ->(operand : Prism::Expr) : Prism::Expr { operand.month }},
    {"week", ->(operand : Prism::Expr) : Prism::Expr { operand.week }},
    {"day", ->(operand : Prism::Expr) : Prism::Expr { operand.day }},
    {"day_of_year", ->(operand : Prism::Expr) : Prism::Expr { operand.day_of_year }},
    {"weekday", ->(operand : Prism::Expr) : Prism::Expr { operand.weekday }},
    {"hour", ->(operand : Prism::Expr) : Prism::Expr { operand.hour }},
    {"minute", ->(operand : Prism::Expr) : Prism::Expr { operand.minute }},
    {"second", ->(operand : Prism::Expr) : Prism::Expr { operand.second }},
    {"sum", ->(operand : Prism::Expr) : Prism::Expr { operand.sum }},
    {"mean", ->(operand : Prism::Expr) : Prism::Expr { operand.mean }},
    {"min", ->(operand : Prism::Expr) : Prism::Expr { operand.min }},
    {"max", ->(operand : Prism::Expr) : Prism::Expr { operand.max }},
    {"count", ->(operand : Prism::Expr) : Prism::Expr { operand.count }},
    {"count_all", ->(operand : Prism::Expr) : Prism::Expr { operand.count_all }},
    {"n_unique", ->(operand : Prism::Expr) : Prism::Expr { operand.n_unique }},
    {"first", ->(operand : Prism::Expr) : Prism::Expr { operand.first }},
    {"last", ->(operand : Prism::Expr) : Prism::Expr { operand.last }},
    {"std", ->(operand : Prism::Expr) : Prism::Expr { operand.std }},
    {"variance", ->(operand : Prism::Expr) : Prism::Expr { operand.variance }},
    {"median", ->(operand : Prism::Expr) : Prism::Expr { operand.median }},
  ]
end

private def dtype_matrix_same_dtype_builders : Array(Tuple(String, DtypeMatrixBinary))
  [
    {"eq", ->(left : Prism::Expr, right : Prism::Expr) : Prism::Expr { left == right }},
    {"lt", ->(left : Prism::Expr, right : Prism::Expr) : Prism::Expr { left < right }},
    {"add", ->(left : Prism::Expr, right : Prism::Expr) : Prism::Expr { left + right }},
    {"sub", ->(left : Prism::Expr, right : Prism::Expr) : Prism::Expr { left - right }},
    {"mul", ->(left : Prism::Expr, right : Prism::Expr) : Prism::Expr { left * right }},
    {"div", ->(left : Prism::Expr, right : Prism::Expr) : Prism::Expr { left / right }},
    {"and", ->(left : Prism::Expr, right : Prism::Expr) : Prism::Expr { left.and(right) }},
  ]
end

private def dtype_matrix_unary_cases(
  frames : Hash(String, Prism::DataFrame),
) : Array(DtypeMatrixCase)
  cases = [] of DtypeMatrixCase
  builders = dtype_matrix_unary_builders

  frames.each do |name, frame|
    operand = col(name)
    builders.each do |(label, build)|
      cases << {"#{label} #{name}", build.call(operand), frame}
    end
  end

  cases
end

private def dtype_matrix_binary_cases(
  columns : Hash(String, Arrow::ArrayBase),
  frames : Hash(String, Prism::DataFrame),
) : Array(DtypeMatrixCase)
  cases = [] of DtypeMatrixCase
  builders = dtype_matrix_same_dtype_builders

  # The same dtype on both sides: every family, so a node that forgets a family
  # (a duration, a dictionary) fails here.
  frames.each do |name, frame|
    builders.each do |(label, build)|
      cases << {"#{label} #{name} #{name}", build.call(col(name), col(name)), frame}
    end
  end

  # Numeric coercion is the cross-product: widths and signedness widen, and the
  # refusals (an unsigned with a signed, a decimal with an integer) are part of
  # the rule. `div` is here because integer division keeps the integer family.
  DTYPE_MATRIX_NUMERIC.each do |left|
    DTYPE_MATRIX_NUMERIC.each do |right|
      frame = dtype_matrix_pair_frame(columns, left, right)
      cases << {"add #{left} #{right}", col(left) + col(right), frame}
      cases << {"div #{left} #{right}", col(left) / col(right), frame}
      cases << {"eq #{left} #{right}", col(left) == col(right), frame}
      cases << {"lt #{left} #{right}", col(left) < col(right), frame}
    end
  end

  # The string and binary layouts unify across widths (`Utf8`/`LargeUtf8`) but
  # not across text and bytes, which is the interesting refusal.
  DTYPE_MATRIX_STRINGS.each do |left|
    DTYPE_MATRIX_STRINGS.each do |right|
      frame = dtype_matrix_pair_frame(columns, left, right)
      cases << {"eq #{left} #{right}", col(left) == col(right), frame}
    end
  end

  # Temporal families are exact: a `Date32` and a `Date64` do not compare
  # without an explicit cast, and that refusal has to come from `dtype`.
  DTYPE_MATRIX_TEMPORAL.each do |left|
    DTYPE_MATRIX_TEMPORAL.each do |right|
      frame = dtype_matrix_pair_frame(columns, left, right)
      cases << {"lt #{left} #{right}", col(left) < col(right), frame}
    end
  end

  # A literal on one side takes the column's dtype when the cast is lossless and
  # widens both sides when it is not, so the literal paths are their own matrix.
  frames.each do |name, frame|
    operand = col(name)
    cases << {"add lit #{name}", operand + Prism.lit(2_i64), frame}
    cases << {"mul float lit #{name}", operand * Prism.lit(1.5), frame}
    cases << {"eq lit #{name}", operand == Prism.lit(2_i64), frame}
    cases << {"fill_null 0 #{name}", operand.fill_null(0_i64), frame}
    cases << {"coalesce null #{name}", operand.coalesce(Prism.lit(nil)), frame}
    cases << {
      "if_else null branch #{name}",
      Prism.if_else(operand.is_not_null, operand, Prism.lit(nil)),
      frame,
    }
  end

  cases
end

private def dtype_matrix_cast_cases(
  frames : Hash(String, Prism::DataFrame),
) : Array(DtypeMatrixCase)
  cases = [] of DtypeMatrixCase

  # Non-strict, because a value the target cannot represent is a cast-time
  # failure, not a dtype question: the pair is what `dtype` answers, and the
  # strict rule is covered by `cast_strict_spec`.
  frames.each do |name, frame|
    DTYPE_MATRIX_CAST_TARGETS.each do |target_label, target|
      cases << {"cast #{name} #{target_label}", col(name).cast(target, strict: false), frame}
    end
  end

  cases
end

private def dtype_matrix_membership_cases(
  columns : Hash(String, Arrow::ArrayBase),
  frames : Hash(String, Prism::DataFrame),
) : Array(DtypeMatrixCase)
  cases = [] of DtypeMatrixCase

  frames.each do |name, frame|
    cases << {"is_in #{name}", col(name).is_in(columns[name]), frame}
  end

  # A set unifies with the column's dtype when they share a family, and refuses
  # when they do not — both have to be decided before the kernel runs.
  {"i32" => "i64", "utf8" => "large_utf8", "i64" => "utf8"}.each do |column, set|
    frame = dtype_matrix_pair_frame(columns, column, set)
    cases << {"is_in #{column} #{set}", col(column).is_in(columns[set]), frame}
  end

  cases
end

describe "expression dtype matrix" do
  it "declares the dtype its evaluation produces for unary nodes" do
    frames = dtype_matrix_frames
    cases = dtype_matrix_unary_cases(frames)

    dtype_matrix_narrowings(cases).should eq(DTYPE_MATRIX_NARROWINGS.sort)
  end

  it "declares the dtype its evaluation produces for binary nodes" do
    columns = dtype_matrix_columns.to_h
    frames = dtype_matrix_frames
    cases = dtype_matrix_binary_cases(columns, frames)

    dtype_matrix_narrowings(cases).should be_empty
  end

  it "declares the dtype its evaluation produces for casts" do
    frames = dtype_matrix_frames
    cases = dtype_matrix_cast_cases(frames)

    dtype_matrix_narrowings(cases).should be_empty
  end

  it "declares the dtype its evaluation produces for membership" do
    columns = dtype_matrix_columns.to_h
    frames = dtype_matrix_frames
    cases = dtype_matrix_membership_cases(columns, frames)

    dtype_matrix_narrowings(cases).should be_empty
  end

  it "refuses a negative slice length with the column named" do
    frame = Prism.from_columns({s: Arrow::StringArray.from_values(["abc"])})

    expect_raises(Prism::DtypeError, /column "s" cannot be sliced to a negative length/) do
      col("s").str_slice(0, -1).dtype(frame.to_arrow.schema)
    end
  end

  it "declares a fixed-width slice's narrowed width" do
    # `FixedSizeBinary(2)` sliced to one byte is a `FixedSizeBinary(1)`: the
    # kernel narrows the value, so the declaration has to follow the offsets
    # instead of repeating the operand's width.
    frame = SpecDtypes.frame(
      Arrow::FixedSizeBinaryArray.try_from_sparse_iter_with_size(
        [Bytes[1_u8, 2_u8], nil, Bytes[3_u8, 4_u8]].each, 2
      ).as(Arrow::ArrayBase)
    )
    schema = frame.to_arrow.schema

    col("v").str_slice(0, 1).dtype(schema).should eq(Arrow::DataType.fixed_size_binary(1))
    col("v").str_slice(1).dtype(schema).should eq(Arrow::DataType.fixed_size_binary(1))
    col("v").str_slice(0).dtype(schema).should eq(Arrow::DataType.fixed_size_binary(2))
    col("v").str_slice(5).dtype(schema).should eq(Arrow::DataType.fixed_size_binary(0))
  end
end
