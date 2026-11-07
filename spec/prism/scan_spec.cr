require "../spec_helper"

include Prism::DSL

# A ten-row frame in three row groups: the only source that really streams, so a
# pushdown that assumes one batch shows up here.
private def scan_path : String
  path = SpecPaths.temp("scan_spec.parquet")
  unless File.exists?(path)
    frame = Prism.from_columns({
      "id" => Arrow::Int64Array.from_values((0...10).map(&.to_i64)),
      "g"  => Arrow::StringArray.from_values((0...10).map { |i| i.even? ? "even" : "odd" }),
      "v"  => Arrow::Float64Array.from_values((0...10).map(&.to_f)),
    })
    Prism.write_parquet(path, frame, row_group_size: 4, compression: :uncompressed)
  end
  path
end

private def scan_frame : Prism::DataFrame
  Prism.read_parquet(scan_path)
end

describe "a Parquet scan with several row groups" do
  it "honours the reader's window and predicate across row groups" do
    frame = scan_frame
    path = scan_path

    Prism.read_parquet(path, limit: 3).to_arrow.should eq(frame.head(3).to_arrow)
    # 5 crosses a row-group boundary.
    Prism.read_parquet(path, limit: 5).to_arrow.should eq(frame.head(5).to_arrow)
    Prism.read_parquet(path, offset: 7).to_arrow.should eq(frame.slice(7, 3).to_arrow)
    Prism.read_parquet(path, offset: 7, limit: 2).to_arrow.should eq(frame.slice(7, 2).to_arrow)
    Prism.read_parquet(path, limit: 0).to_arrow.should eq(frame.head(0).to_arrow)
    Prism.read_parquet(path, offset: 99).to_arrow.should eq(frame.slice(99, 0).to_arrow)

    predicate = col("id") >= lit(6_i64)
    Prism.read_parquet(path, predicate: predicate).to_arrow
      .should eq(frame.filter(predicate).to_arrow)
    # The reader filters first and then keeps the window, even though the matches
    # live in the last row groups.
    Prism.read_parquet(path, predicate: predicate, limit: 2).to_arrow
      .should eq(frame.filter(predicate).head(2).to_arrow)
    Prism.read_parquet(path, predicate: col("id") >= lit(4_i64), offset: 2).to_arrow
      .should eq(frame.filter(col("id") >= lit(4_i64)).slice(2, 4).to_arrow)

    Prism.read_parquet(path, columns: ["id"], limit: 3).to_arrow
      .should eq(frame.select("id").head(3).to_arrow)
  end

  it "answers lazy pipelines like the eager frame" do
    frame = scan_frame
    scan = Prism.scan_parquet(scan_path)
    predicate = col("id") >= lit(6_i64)

    cases = {
      "head"                 => {scan.head(3), frame.head(3)},
      "slice"                => {scan.slice(6, 2), frame.slice(6, 2)},
      "head(0)"              => {scan.head(0), frame.head(0)},
      "select + head"        => {scan.select("id").head(3), frame.select("id").head(3)},
      "filter"               => {scan.filter(predicate), frame.filter(predicate)},
      "filter + head"        => {scan.filter(predicate).head(2), frame.filter(predicate).head(2)},
      "filter + slice"       => {scan.filter(predicate).slice(1, 2), frame.filter(predicate).slice(1, 2)},
      "sort + head"          => {scan.sort_by("v", order: :desc).head(3), frame.sort_by("v", order: :desc).head(3)},
      "sort + slice"         => {scan.sort_by("v").slice(2, 3), frame.sort_by("v").slice(2, 3)},
      "filter + sort + head" => {scan.filter(predicate).sort_by("v", order: :desc).head(2), frame.filter(predicate).sort_by("v", order: :desc).head(2)},
      "group_by + head"      => {scan.group_by("g").aggregate(s: col("v").sum).head(1), frame.group_by("g").aggregate(s: col("v").sum).head(1)},
      "distinct + head"      => {scan.distinct("g").head(1), frame.distinct("g").head(1)},
    }

    cases.each do |label, (lazy, eager)|
      lazy.collect.to_arrow.should eq(eager.to_arrow), label
    end
  end

  it "pushes the window and the predicate into the scan" do
    scan = Prism.scan_parquet(scan_path).filter(col("id") >= lit(6_i64)).head(2)
    plan = scan.explain

    plan.should contain("ScanParquet")
    plan.should contain("predicate:")
    plan.should contain("limit: 2")

    sorted = Prism.scan_parquet(scan_path).sort_by("v").head(3).explain
    sorted.should contain("slice: offset=0 count=3")
    sorted.should_not contain("Limit")
  end
end
