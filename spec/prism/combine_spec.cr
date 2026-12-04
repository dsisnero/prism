require "../spec_helper"

include Prism::DSL

private def nn_schema : Arrow::Schema
  Arrow::Schema.new([
    Arrow::Field.new("k", Arrow::DataType.utf8, false),
    Arrow::Field.new("v", Arrow::DataType.int64, false),
  ])
end

private def nullable_schema : Arrow::Schema
  Arrow::Schema.new([
    Arrow::Field.new("k", Arrow::DataType.utf8, true),
    Arrow::Field.new("v", Arrow::DataType.int64, true),
  ])
end

private def schema_frame(schema : Arrow::Schema, rows : Int32) : Prism::DataFrame
  columns = schema.fields.map do |field|
    array = if field.data_type.kind.utf8?
              Arrow::StringArray.from_nullable(Array(String?).new(rows, "x"))
            else
              Arrow::Int64Array.from_nullable(Array(Int64?).new(rows, 1_i64))
            end
    array.as(Arrow::ArrayBase)
  end

  Prism::DataFrame.new(
    schema,
    rows == 0 ? [] of Arrow::RecordBatch : [Arrow::RecordBatch.try_new(schema, columns)],
  )
end

private def batch_count(frame : Prism::DataFrame) : Int32
  count = 0
  frame.each_batch { |_| count += 1 }
  count
end

private def column_less : Prism::DataFrame
  Prism::DataFrame.new(Arrow::Schema.new([] of Arrow::Field), [] of Arrow::RecordBatch)
end

describe "Prism.concat matrix" do
  it "collapses chunked frames into one batch" do
    frame = Prism.from_columns({
      "v" => Arrow::Int64Array.from_values([1_i64, 2_i64]),
    })
    batch = frame.to_arrow
    chunked = Prism::DataFrame.new(
      frame.schema, [batch.slice(0, 1), batch.slice(1, 1)]
    )

    stacked = Prism.concat([chunked, frame])

    stacked.row_count.should eq(4)
    batch_count(stacked).should eq(1)
    stacked["v"].to_a.should eq([1_i64, 2_i64, 1_i64, 2_i64])
    batch_count(Prism.concat([chunked])).should eq(1)
  end

  it "lets a zero-row seed borrow the schema of the frame with rows" do
    reference = schema_frame(nn_schema, 2)
    empty_loose = schema_frame(nullable_schema, 0)

    [Prism.concat([empty_loose, reference]), Prism.concat([reference, empty_loose])].each do |stacked|
      stacked.row_count.should eq(2)
      stacked.schema.should eq(reference.schema)
    end
  end

  it "keeps the first schema when every frame is empty" do
    loose = schema_frame(nullable_schema, 0)
    stacked = Prism.concat([loose, loose])

    stacked.row_count.should eq(0)
    stacked.schema.should eq(loose.schema)
    batch_count(stacked).should eq(0)
  end

  it "unions the nullability of the frames it stacks" do
    reference = schema_frame(nn_schema, 2)
    loose = schema_frame(nullable_schema, 1)

    [Prism.concat([reference, loose]), Prism.concat([loose, reference])].each do |stacked|
      stacked.row_count.should eq(3)
      stacked.schema.fields.map(&.nullable?).should eq([true, true])
      stacked["k"].to_a.should eq(["x", "x", "x"])
    end
  end

  it "keeps a column non-null when only a zero-row frame is loose" do
    reference = schema_frame(nn_schema, 2)
    empty_loose = schema_frame(nullable_schema, 0)

    stacked = Prism.concat([reference, empty_loose, reference])
    stacked.schema.should eq(reference.schema)
    stacked.row_count.should eq(4)
  end

  it "names the column and the difference when a frame does not fit" do
    frame = Prism.from_columns({
      "k" => Arrow::StringArray.from_values(["a"]),
      "v" => Arrow::Int64Array.from_values([1_i64]),
    })

    reordered = Prism.from_columns({
      "v" => Arrow::Int64Array.from_values([9_i64]),
      "k" => Arrow::StringArray.from_values(["z"]),
    })
    expect_raises(Prism::SchemaError, /column 0: expected "k", got "v"/) do
      Prism.concat([frame, reordered])
    end

    extra = Prism.from_columns({
      "k" => Arrow::StringArray.from_values(["x"]),
      "v" => Arrow::Int64Array.from_values([1_i64]),
      "w" => Arrow::Int64Array.from_values([2_i64]),
    })
    expect_raises(Prism::SchemaError, /unexpected column "w"/) { Prism.concat([frame, extra]) }

    narrow = Prism.from_columns({
      "k" => Arrow::StringArray.from_values(["x"]),
      "v" => Arrow::Int32Array.from_values([1_i32]),
    })
    expect_raises(Prism::SchemaError, /column v: Int64 vs Int32/) do
      Prism.concat([frame, narrow])
    end
  end

  it "stacks column-less frames into a column-less frame" do
    stacked = Prism.concat([column_less, column_less])

    stacked.column_names.should be_empty
    stacked.row_count.should eq(0)
    batch_count(stacked).should eq(0)
  end

  it "rejects an empty list" do
    expect_raises(ArgumentError, /at least one frame/) do
      Prism.concat([] of Prism::DataFrame)
    end
  end
end

describe "DataFrame#hstack matrix" do
  it "keeps each side's nullability and consolidates the chunks" do
    left = Prism.from_columns({"a" => Arrow::Int64Array.from_values([1_i64, 2_i64])})
    right = Prism.from_columns({"b" => Arrow::StringArray.from_nullable(["x", nil])})

    stacked = left.hstack(right)

    stacked.column_names.should eq(["a", "b"])
    stacked.schema.field_with_name("a").nullable?.should be_false
    stacked.schema.field_with_name("b").nullable?.should be_true
    stacked.rows.should eq([
      {"a" => 1_i64, "b" => "x"},
      {"a" => 2_i64, "b" => nil},
    ])

    batch = left.to_arrow
    chunked = Prism::DataFrame.new(
      left.schema, [batch.slice(0, 1), batch.slice(1, 1)]
    )
    batch_count(chunked.hstack(right)).should eq(1)
  end

  it "stacks two column-less frames without reaching into Arrow" do
    stacked = column_less.hstack(column_less)

    stacked.column_names.should be_empty
    stacked.row_count.should eq(0)
  end

  it "stacks a column-less frame beside a zero-row one" do
    empty = Prism.from_columns({"a" => Arrow::Int64Array.from_values([] of Int64)})

    stacked = column_less.hstack(empty)

    stacked.column_names.should eq(["a"])
    stacked.row_count.should eq(0)
  end

  it "stacks zero-row frames" do
    left = Prism.from_columns({"a" => Arrow::Int64Array.from_values([] of Int64)})
    right = Prism.from_columns({"b" => Arrow::StringArray.from_values([] of String)})

    stacked = left.hstack(right)

    stacked.row_count.should eq(0)
    stacked.column_names.should eq(["a", "b"])
  end

  it "rejects different row counts and duplicate names" do
    left = Prism.from_columns({"a" => Arrow::Int64Array.from_values([1_i64, 2_i64])})
    short = Prism.from_columns({"b" => Arrow::Int64Array.from_values([1_i64])})

    expect_raises(ArgumentError, /equal row counts \(got 2 and 1\)/) do
      left.hstack(short)
    end
    expect_raises(Prism::DuplicateColumn, /column "a"/) { left.hstack(left) }
  end
end
