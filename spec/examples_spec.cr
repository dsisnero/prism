require "./spec_helper"

# The examples are the code a reader copies out of the README, so they are
# compiled and executed rather than eyeballed. Each one costs a full dependency
# compile, so this file is opt-in:
#
#     PRISM_EXAMPLE_SPECS=1 make test
#
# The markers are the lines the examples print on purpose: stable, greppable
# summaries rather than table formatting, which would make the spec brittle.
private EXAMPLE_OUTPUT = {
  "quickstart" => [
    "rows: 5, columns: 4",
    "filtered rows: 1",
    "grouped rows: 3",
    "joined rows: 5",
    "top region total: 7",
  ],
  "parquet" => [
    "rows read: 5",
    "projected columns: region, price",
    "predicate rows: 3",
    "projection: [region, qty]",
  ],
  "expressions" => [
    "select rows: 3",
    "with_columns names: a,b,name,total,label",
    "cast dtype: Float64",
    "string prefixes: [\"alp\", \"bet\", \"gam\"]",
  ],
  "missing_data" => [
    "chunks: 3",
    "is_null: [true, false, true, true, false, true]",
    "fill forward: [nil, 10, 10, 10, 50, 50]",
    "fill backward: [10, 10, 50, 50, 50, nil]",
    "lazy values: [50, 50]",
  ],
  "aggregation" => [
    "grouped regions: [\"west\", \"east\"]",
    "grouped qty: [9, 6]",
    "sorted regions: [\"east\", \"west\"]",
    "null keys dropped: [4]",
  ],
  "joins" => [
    "inner rows: 3",
    "left rows: 4",
    "semi rows: 2",
    "concat nullable: true",
    "hstack names: id,name,score",
  ],
  "lazy" => [
    "lazy pending: true",
    "predicate: gt(col:price,lit:15.0)",
    "collected qty: [5, 4]",
    "window predicate on the scan: false",
  ],
  "time_series" => [
    "chunks: 2",
    "at decodes to: Time",
    "rank: [2, 3, 1, 4]",
    "moving average: [nil, 11.0, 10.5, 12.0]",
  ],
  "interop" => [
    "columns: reading, label",
    "Arrow.array dtype: Int64",
    "stacked rows: 3, nullable: true",
    "size: 3, non-null: 2, nulls: 1",
    "doubled: [3.0, nil, 6.0]",
    "member: [true, nil, false]",
    "member nulls: [true, false, false]",
    "csv rows: 3, dtypes: Float64, Utf8",
    "csv with schema: Float32",
    "ipc file rows: 3",
    "ipc stream rows: 3",
    "parquet filtered rows: 2",
    "plan rows: 2",
    "metadata: celsius",
  ],
}

if ENV["PRISM_EXAMPLE_SPECS"]?
  describe "examples" do
    it "keeps every example in examples/" do
      Dir.exists?("examples").should be_true
      # One per Polars user-guide chapter Prism covers, the README quickstart,
      # the Parquet deep dive, the interop recipes and the interactive viewer.
      Dir.glob("examples/*.cr").size.should be >= 10
    end

    EXAMPLE_OUTPUT.each do |name, markers|
      it "runs examples/#{name}.cr and prints its documented output" do
        output = `crystal run --no-color examples/#{name}.cr 2>&1`
        status = $?
        status.success?.should be_true
        markers.each { |marker| output.should contain(marker) }
      end
    end

    # The viewer needs a terminal, so it is compiled but not run: a syntax or
    # API error is what this catches.
    it "compiles examples/viewer.cr" do
      output = `crystal build --no-codegen --no-color examples/viewer.cr 2>&1`
      $?.success?.should be_true
      output.should_not contain("Error")
    end
  end
end
