require "../spec_helper"
require "../../src/prism/bubbles"

private def bubbles_frame : Prism::DataFrame
  Prism.from_columns({
    "name" => Arrow::StringArray.from_nullable(["ann", nil, "日本語", "a\nb"]),
    "qty"  => Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64]),
  })
end

private def plain(model : Bubbles::Table::Model) : String
  Ansi.strip(model.view)
end

describe Prism::BubblesTable do
  it "builds one column per frame column, with escaped titles and display widths" do
    model = Prism::BubblesTable.build(bubbles_frame)

    model.columns.map(&.title).should eq(["name", "qty"])
    # `name` holds "日本語", six terminal columns wide, so the column is six
    # rather than the three characters `String#size` counts.
    model.columns[0].width.should eq(6)
    model.columns[1].width.should eq(3)
  end

  it "sizes the viewport, so the rows are visible" do
    model = Prism::BubblesTable.build(bubbles_frame)

    # Two cells of padding (one column each side) per column.
    model.viewport_width.should eq(6 + 2 + 3 + 2)
    plain(model).should contain("ann")
    plain(model).should contain("日本語")
  end

  it "takes a wider viewport and a height" do
    model = Prism::BubblesTable.build(bubbles_frame, width: 40, height: 6)

    model.viewport_width.should eq(40)
    # `height` is the whole widget: the header plus the viewport.
    model.viewport_height.should eq(5)
    model.focused?.should be_true
  end

  it "floats every row, so the viewport can scroll" do
    frame = Prism.from_columns({
      "n" => Arrow::Int64Array.from_values((0_i64...30_i64).to_a),
    })
    model = Prism::BubblesTable.build(frame)

    model.rows.size.should eq(30)
    model.rows.first.should eq(["0"])
    model.rows.last.should eq(["29"])
  end

  it "formats and escapes cells like the plain renderer" do
    model = Prism::BubblesTable.build(bubbles_frame, max_string: 6)

    model.rows[1].should eq(["null", "2"])
    model.rows[3].should eq(["a\\nb", "4"])
    model.rows[2][0].should eq("日本語")
  end

  it "truncates cells with max_string" do
    frame = Prism.from_columns({"s" => Arrow::StringArray.from_values(["abcdefgh"])})
    model = Prism::BubblesTable.build(frame, max_string: 4)

    model.rows.first.should eq(["a..."])
    model.columns.first.width.should eq(4)
  end

  it "can put the dtype labels first" do
    model = Prism::BubblesTable.build(bubbles_frame, dtypes: true)

    model.rows.first.should eq(["str", "i64"])
    model.rows.size.should eq(5)
    # The dtype label widens the column it heads.
    model.columns[1].width.should eq(3)
  end

  it "takes the column window the plain renderer takes" do
    columns = {} of String => Arrow::ArrayBase
    10.times { |index| columns["c#{index}"] = Arrow::Int64Array.from_values([index.to_i64]) }

    model = Prism::BubblesTable.build(Prism.from_columns(columns), max_cols: 4)

    model.columns.map(&.title).should eq(["c0", "c1", "...", "c8", "c9"])
  end

  it "can start unfocused" do
    Prism::BubblesTable.build(bubbles_frame, focus: false).focused?.should be_false
  end

  it "builds an empty model for a frame with no columns" do
    frame = Prism::DataFrame.new(Arrow::Schema.new([] of Arrow::Field), [] of Arrow::RecordBatch)
    model = Prism::BubblesTable.build(frame)

    model.columns.should be_empty
    model.rows.should be_empty
  end

  it "is available as a DataFrame method" do
    model = bubbles_frame.to_bubbles_table

    model.columns.map(&.title).should eq(["name", "qty"])
    plain(model).should contain("ann")
  end
end
