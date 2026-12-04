require "../spec_helper"

include Prism::DSL

# One batch per frame, so a mismatch has two schemas that differ in exactly one
# way. The message must name that difference: names alone print two identical
# lists when only the dtype or the nullability differs.
private def frame_with(field : Arrow::Field, array : Arrow::ArrayBase) : Arrow::RecordBatch
  Arrow::RecordBatch.try_new(Arrow::Schema.new([field]), [array])
end

# One array per dtype, two rows with a null where the dtype allows one. The
# round trip must not need to know which dtype it is carrying.
private def round_trip_cases : Array(Tuple(String, Arrow::ArrayBase))
  list_field = Arrow::Field.new("item", Arrow::DataType.int64, true)
  map_first = [{"a", 1_i64.as(Int64?)}] of Tuple(String, Int64?)
  map_second = [{"b", 2_i64.as(Int64?)}] of Tuple(String, Int64?)

  [
    {"int8", Arrow::PrimitiveArray(Int8).from_nullable([1_i8, nil]).as(Arrow::ArrayBase)},
    {"int64", Arrow::Int64Array.from_nullable([1_i64, nil]).as(Arrow::ArrayBase)},
    {"uint64", Arrow::PrimitiveArray(UInt64).from_nullable([1_u64, nil]).as(Arrow::ArrayBase)},
    {"float16", Arrow::PrimitiveArray(Arrow::Float16).from_values([
      Arrow::Float16.from_f32(1.5_f32), Arrow::Float16::NAN,
    ]).as(Arrow::ArrayBase)},
    {"float64", Arrow::Float64Array.from_nullable([1.5, nil]).as(Arrow::ArrayBase)},
    {"boolean", Arrow::BooleanArray.from_nullable([true, nil]).as(Arrow::ArrayBase)},
    {"utf8", Arrow::StringArray.from_nullable(["a", nil]).as(Arrow::ArrayBase)},
    {"large_utf8", Arrow::LargeStringArray.from_nullable(["a", nil]).as(Arrow::ArrayBase)},
    {"utf8_view", Arrow::StringViewArray.from_nullable(["a", nil]).as(Arrow::ArrayBase)},
    {"binary", Arrow::BinaryArray.from_nullable([Bytes[1], nil]).as(Arrow::ArrayBase)},
    {"large_binary", Arrow::LargeBinaryArray.from_nullable([Bytes[1], nil]).as(Arrow::ArrayBase)},
    {"binary_view", Arrow::BinaryViewArray.from_nullable([Bytes[1], nil]).as(Arrow::ArrayBase)},
    {"fixed_size_binary", Arrow::FixedSizeBinaryArray.new([
      Bytes[1, 1], nil,
    ] of Bytes?).as(Arrow::ArrayBase)},
    {"decimal32", Arrow::PrimitiveArray(Int32).from_values([123_i32, 0_i32])
      .with_data_type(Arrow::DataType.decimal32(10, 2)).as(Arrow::ArrayBase)},
    {"decimal64", Arrow::PrimitiveArray(Int64).from_values([123_i64, 0_i64])
      .with_data_type(Arrow::DataType.decimal64(18, 2)).as(Arrow::ArrayBase)},
    {"decimal128", Arrow::PrimitiveArray(Int128).from_values([123_i128, 0_i128])
      .with_data_type(Arrow::DataType.decimal128(38, 2)).as(Arrow::ArrayBase)},
    {"decimal256", Arrow::PrimitiveArray(Arrow::I256).from_values([
      Arrow::I256.from_i128(123_i128), Arrow::I256.from_i128(0_i128),
    ]).with_data_type(Arrow::DataType.decimal256(76, 2)).as(Arrow::ArrayBase)},
    {"date32", Arrow::PrimitiveArray(Int32).from_values([1_i32, 0_i32])
      .with_data_type(Arrow::DataType.date32).as(Arrow::ArrayBase)},
    {"date64", Arrow::PrimitiveArray(Int64).from_values([86_400_000_i64, 0_i64])
      .with_data_type(Arrow::DataType.date64).as(Arrow::ArrayBase)},
    {"time32", Arrow::PrimitiveArray(Int32).from_values([1_i32, 0_i32])
      .with_data_type(Arrow::DataType.time32(Arrow::TimeUnit::Second)).as(Arrow::ArrayBase)},
    {"time64", Arrow::PrimitiveArray(Int64).from_values([1_i64, 0_i64])
      .with_data_type(Arrow::DataType.time64(Arrow::TimeUnit::Nanosecond)).as(Arrow::ArrayBase)},
    {"timestamp", Arrow::PrimitiveArray(Int64).from_values([1_i64, 0_i64])
      .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Second)).as(Arrow::ArrayBase)},
    {"timestamp_tz", Arrow::PrimitiveArray(Int64).from_values([1_000_i64, 0_i64])
      .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "UTC"))
      .as(Arrow::ArrayBase)},
    {"duration", Arrow::PrimitiveArray(Int64).from_values([1_i64, 0_i64])
      .with_data_type(Arrow::DataType.duration(Arrow::TimeUnit::Millisecond)).as(Arrow::ArrayBase)},
    {"interval", Arrow::PrimitiveArray(Int32).from_values([1_i32, 0_i32])
      .with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::YearMonth)).as(Arrow::ArrayBase)},
    {"list", Arrow::ListArray.from_iter_primitive(Int64, [
      [1_i64] of Int64?, nil,
    ] of Array(Int64?)?).as(Arrow::ArrayBase)},
    {"large_list", Arrow::LargeListArray.from_iter_primitive(Int64, [
      [1_i64] of Int64?, nil,
    ] of Array(Int64?)?).as(Arrow::ArrayBase)},
    {"fixed_size_list", Arrow::FixedSizeListArray.from_iter_primitive(Int64, [
      [1_i64, 2_i64] of Int64?, [3_i64, nil] of Int64?,
    ] of Array(Int64?)?, 2).as(Arrow::ArrayBase)},
    {"list_view", Arrow::ListViewArray.try_new(
      list_field,
      Arrow::ScalarBuffer(Int32).from([0_i32, 1_i32]),
      Arrow::ScalarBuffer(Int32).from([1_i32, 1_i32]),
      Arrow::Int64Array.from_values([1_i64, 2_i64]).as(Arrow::ArrayBase),
    ).as(Arrow::ArrayBase)},
    {"large_list_view", Arrow::LargeListViewArray.try_new(
      list_field,
      Arrow::ScalarBuffer(Int64).from([0_i64, 1_i64]),
      Arrow::ScalarBuffer(Int64).from([1_i64, 1_i64]),
      Arrow::Int64Array.from_values([1_i64, 2_i64]).as(Arrow::ArrayBase),
    ).as(Arrow::ArrayBase)},
    {"struct", Arrow::StructArray.new(
      Arrow::Fields.new([Arrow::Field.new("x", Arrow::DataType.int64, true)]),
      [Arrow::Int64Array.from_nullable([1_i64, nil]).as(Arrow::ArrayBase)],
    ).as(Arrow::ArrayBase)},
    {"map", Arrow::MapArray.from_vec_of_maps(
      [map_first, map_second] of Array(Tuple(String, Int64?))?, false
    ).as(Arrow::ArrayBase)},
    {"dictionary", Arrow::DictionaryArray(Int32).new(
      Arrow::PrimitiveArray(Int32).from_values([0_i32, 1_i32]),
      Arrow::StringArray.from_values(["a", "b"]).as(Arrow::ArrayBase),
    ).as(Arrow::ArrayBase)},
    {"run_end", Arrow::RunArray(Int32).try_new(
      Arrow::PrimitiveArray(Int32).from_values([1_i32, 2_i32]),
      Arrow::PrimitiveArray(Int64).from_nullable([5_i64, nil]),
    ).as(Arrow::ArrayBase)},
    {"null", Arrow::NullArray.new(2).as(Arrow::ArrayBase)},
  ]
end

describe "Arrow round trip" do
  it "wraps one batch without copying it, keeping the schema" do
    round_trip_cases.each do |(label, array)|
      batch = Arrow::RecordBatch.from_columns({"v" => array})
      frame = Prism.from_arrow(batch)
      back = frame.to_arrow

      back.schema.should eq(batch.schema), "#{label} schema"
      back.schema.fields[0].data_type.should eq(array.data_type), "#{label} dtype"
      back.column(0).same?(array).should be_true, "#{label} zero copy"
      # Compared through `inspect`: a Float16 NaN does not equal itself, exactly
      # as a Float64 one does not, so `eq` cannot be the assertion here.
      Prism::Values.extract(back.column(0)).map(&.inspect)
        .should eq(Prism::Values.extract(array).map(&.inspect)), "#{label} values"
    end
  end

  it "concatenates chunks into one batch with the schema and values intact" do
    round_trip_cases.each do |(label, array)|
      batch = Arrow::RecordBatch.from_columns({"v" => array})
      schema = batch.schema
      first = Arrow::RecordBatch.try_new(schema, [array.slice(0, 1)] of Arrow::ArrayBase)
      second = Arrow::RecordBatch.try_new(schema, [array.slice(1, 1)] of Arrow::ArrayBase)
      frame = Prism.from_batches([first, second])

      frame.schema.should eq(schema), "#{label} frame schema"
      frame.row_count.should eq(2), "#{label} row count"
      batches = [] of Arrow::RecordBatch
      frame.each_batch { |chunk| batches << chunk }
      batches.size.should eq(2), "#{label} chunk count"

      back = frame.to_arrow
      back.num_rows.should eq(2), "#{label} rows"
      back.schema.should eq(schema), "#{label} back schema"
      # Compared through `inspect`: a Float16 NaN does not equal itself, exactly
      # as a Float64 one does not, so `eq` cannot be the assertion here.
      Prism::Values.extract(back.column(0)).map(&.inspect)
        .should eq(Prism::Values.extract(array).map(&.inspect)), "#{label} values"
    end
  end

  it "unifies chunked dictionaries and keeps run-end encoding" do
    dictionary = Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.utf8)
    dictionary_schema = Arrow::Schema.new([Arrow::Field.new("v", dictionary, true)])
    first_dictionary = Arrow::RecordBatch.try_new(dictionary_schema, [
      Arrow::DictionaryArray(Int32).new(
        Arrow::PrimitiveArray(Int32).from_values([0_i32]),
        Arrow::StringArray.from_values(["a"]).as(Arrow::ArrayBase),
      ).as(Arrow::ArrayBase),
    ])
    second_dictionary = Arrow::RecordBatch.try_new(dictionary_schema, [
      Arrow::DictionaryArray(Int32).new(
        Arrow::PrimitiveArray(Int32).from_values([0_i32]),
        Arrow::StringArray.from_values(["b"]).as(Arrow::ArrayBase),
      ).as(Arrow::ArrayBase),
    ])
    back = Prism.from_batches([first_dictionary, second_dictionary]).to_arrow
    back.schema.fields[0].data_type.should eq(dictionary)
    Prism::Values.extract(back.column(0)).should eq(["a", "b"])

    run_type = Arrow::DataType.run_end_encoded(
      Arrow::Field.new("run_ends", Arrow::DataType.int32, false),
      Arrow::Field.new("values", Arrow::DataType.int64, true),
    )
    run_schema = Arrow::Schema.new([Arrow::Field.new("v", run_type, true)])
    first_run = Arrow::RecordBatch.try_new(run_schema, [
      Arrow::RunArray(Int32).try_new(
        Arrow::PrimitiveArray(Int32).from_values([1_i32]),
        Arrow::PrimitiveArray(Int64).from_values([5_i64]),
      ).as(Arrow::ArrayBase),
    ])
    second_run = Arrow::RecordBatch.try_new(run_schema, [
      Arrow::RunArray(Int32).try_new(
        Arrow::PrimitiveArray(Int32).from_values([1_i32]),
        Arrow::PrimitiveArray(Int64).from_nullable([nil]),
      ).as(Arrow::ArrayBase),
    ])
    run_back = Prism.from_batches([first_run, second_run]).to_arrow
    run_back.schema.fields[0].data_type.should eq(run_type)
    Prism::Values.extract(run_back.column(0)).should eq([5_i64, nil])
  end

  it "keeps a zero-row batch and a schema-only frame" do
    empty = Arrow::Int64Array.from_values([] of Int64).as(Arrow::ArrayBase)
    frame = Prism.from_arrow(Arrow::RecordBatch.from_columns({"v" => empty}))
    frame.row_count.should eq(0)
    frame.column_names.should eq(["v"])
    frame.to_arrow.num_rows.should eq(0)
    frame.to_arrow.schema.fields[0].data_type.should eq(Arrow::DataType.int64)

    schema = Arrow::Schema.new([Arrow::Field.new("v", Arrow::DataType.utf8, true)])
    only_schema = Prism.from_batches([] of Arrow::RecordBatch, schema: schema)
    only_schema.row_count.should eq(0)
    only_schema.column_names.should eq(["v"])
    only_schema.dtypes["v"].should eq(Arrow::DataType.utf8)
    only_schema.to_arrow.schema.should eq(schema)
  end

  describe "schema mismatch messages" do
    it "names a dtype difference" do
      narrow = frame_with(
        Arrow::Field.new("v", Arrow::DataType.int64, true),
        Arrow::Int64Array.from_values([1_i64]).as(Arrow::ArrayBase),
      )
      wide = frame_with(
        Arrow::Field.new("v", Arrow::DataType.utf8, true),
        Arrow::StringArray.from_values(["a"]).as(Arrow::ArrayBase),
      )

      expect_raises(Prism::SchemaError, /column v: Int64 vs Utf8/) do
        Prism.from_batches([narrow, wide])
      end
    end

    it "unions a nullability difference instead of naming it" do
      strict = frame_with(
        Arrow::Field.new("v", Arrow::DataType.int64, false),
        Arrow::Int64Array.from_values([1_i64]).as(Arrow::ArrayBase),
      )
      loose = frame_with(
        Arrow::Field.new("v", Arrow::DataType.int64, true),
        Arrow::Int64Array.from_nullable([nil]).as(Arrow::ArrayBase),
      )

      [Prism.from_batches([strict, loose]), Prism.from_batches([loose, strict])].each do |frame|
        frame.schema.fields[0].nullable?.should be_true
        frame.row_count.should eq(2)
      end

      # An explicit schema is the contract: a batch that may carry nulls cannot
      # be restamped under a non-null field, and the message names the column.
      expect_raises(Prism::SchemaError, /column v: expected non-null, got nullable/) do
        Prism.from_batches([loose], schema: strict.schema)
      end
    end

    it "names a column-name difference and a column-count difference" do
      first = frame_with(
        Arrow::Field.new("v", Arrow::DataType.int64, true),
        Arrow::Int64Array.from_values([1_i64]).as(Arrow::ArrayBase),
      )
      renamed = frame_with(
        Arrow::Field.new("w", Arrow::DataType.int64, true),
        Arrow::Int64Array.from_values([2_i64]).as(Arrow::ArrayBase),
      )
      expect_raises(Prism::SchemaError, /column 0: expected "v", got "w"/) do
        Prism.from_batches([first, renamed])
      end

      pair = Arrow::RecordBatch.try_new(
        Arrow::Schema.new([
          Arrow::Field.new("a", Arrow::DataType.int64, true),
          Arrow::Field.new("b", Arrow::DataType.int64, true),
        ]),
        [
          Arrow::Int64Array.from_values([1_i64]).as(Arrow::ArrayBase),
          Arrow::Int64Array.from_values([2_i64]).as(Arrow::ArrayBase),
        ],
      )
      only_a = frame_with(
        Arrow::Field.new("a", Arrow::DataType.int64, true),
        Arrow::Int64Array.from_values([1_i64]).as(Arrow::ArrayBase),
      )

      expect_raises(Prism::SchemaError, /column 0: expected "a", got "v"/) do
        Prism.from_batches([pair, first])
      end
      expect_raises(Prism::SchemaError, /missing column "b"/) do
        Prism.from_batches([pair, only_a])
      end
      expect_raises(Prism::SchemaError, /unexpected column "b"/) do
        Prism.from_batches([only_a, pair])
      end
    end
  end
end
