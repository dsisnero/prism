require "../../spec_helper"

include Prism::DSL

private def infer(csv : String, **options)
  Prism.read_csv(IO::Memory.new(csv), **options)
end

private def dtype(csv : String, **options) : Arrow::DataType
  infer(csv, **options).schema.fields.first.data_type
end

# What `read_csv` guesses for each value shape. The rules are `arrow-cr`'s
# (arrow-rs' regex classifier), so a shape that differs from Polars' parse-based
# inference is recorded here rather than left to be rediscovered.
describe "CSV inference matrix" do
  it "infers integers, floats, booleans and their mixed forms" do
    dtype("v\n1\n-2\n").should eq(Arrow::DataType.int64)
    # Leading zeros and `-0` are still integers; the text is not preserved.
    infer("v\n001\n-0\n")["v"].to_a.should eq([1_i64, 0_i64])

    dtype("v\n1e5\n2.5e-3\n").should eq(Arrow::DataType.float64)
    infer("v\n1e5\n")["v"].to_a.should eq([100_000.0])
    dtype("v\n.5\n1.\n").should eq(Arrow::DataType.float64)
    dtype("v\nNaN\ninf\n-inf\n").should eq(Arrow::DataType.float64)

    dtype("v\ntrue\nFALSE\n").should eq(Arrow::DataType.boolean)
    infer("v\ntrue\nFALSE\n")["v"].to_a.should eq([true, false])

    # Ints widen to float, and anything with text stays text.
    dtype("v\n1\n1.5\n").should eq(Arrow::DataType.float64)
    dtype("v\n1\nabc\n").should eq(Arrow::DataType.utf8)
    dtype("v\ntrue\n1\n").should eq(Arrow::DataType.utf8)
  end

  it "keeps a value it cannot type as text" do
    # An integer wider than i64 stays text rather than becoming a lossy float.
    dtype("v\n99999999999999999999\n").should eq(Arrow::DataType.utf8)
    infer("v\n99999999999999999999\n")["v"].to_a.should eq(["99999999999999999999"])

    # Whitespace and underscores are significant, so neither is a number.
    dtype("v\n 1 \n").should eq(Arrow::DataType.utf8)
    dtype("v\n1_000\n").should eq(Arrow::DataType.utf8)

    # A leading `+` is not part of arrow-rs' integer pattern, even though the
    # parser would accept it: the column is text (Polars' own inference, which
    # parses, would call it an integer).
    dtype("v\n+2\n").should eq(Arrow::DataType.utf8)
    infer("v\n+2\n")["v"].to_a.should eq(["+2"])

    # A high-precision decimal becomes Float64, so the extra digits are rounded.
    dtype("v\n1.23456789012345678901234567890\n").should eq(Arrow::DataType.float64)
  end

  it "infers well-formed dates and timestamps" do
    dtype("v\n2024-01-02\n").should eq(Arrow::DataType.date32)
    dtype("v\n2024-01-02T03:04:05Z\n").should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Second))
    dtype("v\n2024-01-02T03:04:05.123Z\n").should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond))

    # A date and a timestamp in one column promote to the timestamp precision.
    mixed = infer("v\n2024-01-02\n2024-01-03T00:00:00Z\n")
    mixed.dtypes["v"].should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Second))
    mixed.rows.should eq([
      {"v" => Time.utc(2024, 1, 2)},
      {"v" => Time.utc(2024, 1, 3)},
    ])

    # A date shape is not a non-date string: these stay text.
    dtype("v\n01/02/2024\n").should eq(Arrow::DataType.utf8)
    dtype("v\n2024-01\n").should eq(Arrow::DataType.utf8)
  end

  it "falls back to text for a date-shaped column the window cannot parse" do
    # `arrow-cr` classifies a date by shape, so an impossible date was inferred as
    # Date32 and then failed the read. A value it cannot parse must read as text.
    frame = infer("v\n2024-13-45\n")
    frame.dtypes["v"].should eq(Arrow::DataType.utf8)
    frame["v"].to_a.should eq(["2024-13-45"])

    timestamp = infer("v\n2024-01-02T25:99:99Z\n")
    timestamp.dtypes["v"].should eq(Arrow::DataType.utf8)
    timestamp["v"].to_a.should eq(["2024-01-02T25:99:99Z"])

    # One bad value is enough, and the good ones in the same column stay text.
    mixed = infer("v\n2024-01-02\n2024-13-45\n")
    mixed.dtypes["v"].should eq(Arrow::DataType.utf8)
    mixed["v"].to_a.should eq(["2024-01-02", "2024-13-45"])
  end

  it "keeps the null fallback and the empty-window rule" do
    # A blank line is not a record, so a one-column file needs a quoted empty
    # cell to hold a null; a window with no values infers Utf8, not Null.
    dtype("a,b\n,\n,\n").should eq(Arrow::DataType.utf8)
    infer("a,b\n,1\n").dtypes["b"].should eq(Arrow::DataType.int64)
    infer("a,b\n,1\n")["a"].to_a.should eq([nil])
    infer("a,b\n,1\n")["b"].to_a.should eq([1_i64])
  end

  it "leaves dates alone when the dtype is supplied" do
    schema = Arrow::Schema.new([Arrow::Field.new("v", Arrow::DataType.date32, true)])

    # With an explicit schema the value is the user's contract: an unparseable one
    # raises, naming the value and the column.
    expect_raises(Arrow::ArrowError, /2024-13-45/) do
      Prism.read_csv(IO::Memory.new("v\n2024-13-45\n"), schema: schema)
    end
  end
end
