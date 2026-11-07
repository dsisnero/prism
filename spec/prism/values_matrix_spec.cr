require "../spec_helper"

include Prism::DSL

# The materialization matrix: one array per dtype `Prism::Values` dispatches on,
# every shape three rows long with a null in the middle, so the same cases can be
# read whole, sliced and indexed.
private def materialization_cases : Array(Tuple(String, Arrow::ArrayBase))
  list_field = Arrow::Field.new("item", Arrow::DataType.int64, true)
  run_type = Arrow::DataType.run_end_encoded(
    Arrow::Field.new("run_ends", Arrow::DataType.int32, false),
    Arrow::Field.new("values", Arrow::DataType.int64, true),
  )
  map_first = [{"a", 1_i64.as(Int64?)}] of Tuple(String, Int64?)
  map_second = [{"b", 2_i64.as(Int64?)}] of Tuple(String, Int64?)

  [
    {"int64", Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64]).as(Arrow::ArrayBase)},
    {"uint64", Arrow::PrimitiveArray(UInt64).from_nullable([1_u64, nil, 3_u64]).as(Arrow::ArrayBase)},
    {"float64", Arrow::Float64Array.from_nullable([1.5, nil, 3.5]).as(Arrow::ArrayBase)},
    {"float16", Arrow::PrimitiveArray(Arrow::Float16).from_values([
      Arrow::Float16.from_f32(1.5_f32), Arrow::Float16::NAN, Arrow::Float16.from_f32(-2.25_f32),
    ]).as(Arrow::ArrayBase)},
    {"boolean", Arrow::BooleanArray.from_nullable([true, nil, false]).as(Arrow::ArrayBase)},
    {"utf8", Arrow::StringArray.from_nullable(["a", nil, "c"]).as(Arrow::ArrayBase)},
    {"large_utf8", Arrow::LargeStringArray.from_nullable(["a", nil, "c"]).as(Arrow::ArrayBase)},
    {"utf8_view", Arrow::StringViewArray.from_nullable(["a", nil, "c"]).as(Arrow::ArrayBase)},
    {"binary", Arrow::BinaryArray.from_nullable([Bytes[1], nil, Bytes[3]]).as(Arrow::ArrayBase)},
    {"large_binary", Arrow::LargeBinaryArray.from_nullable([Bytes[1], nil, Bytes[3]]).as(Arrow::ArrayBase)},
    {"binary_view", Arrow::BinaryViewArray.from_nullable([Bytes[1], nil, Bytes[3]]).as(Arrow::ArrayBase)},
    {"fixed_size_binary", Arrow::FixedSizeBinaryArray.new([
      Bytes[1, 1], nil, Bytes[3, 3],
    ] of Bytes?).as(Arrow::ArrayBase)},
    {"decimal32", Arrow::PrimitiveArray(Int32).from_values([123_i32, 0_i32, -456_i32])
      .with_data_type(Arrow::DataType.decimal32(10, 2)).as(Arrow::ArrayBase)},
    {"decimal64", Arrow::PrimitiveArray(Int64).from_values([123_i64, 0_i64, -456_i64])
      .with_data_type(Arrow::DataType.decimal64(18, 2)).as(Arrow::ArrayBase)},
    {"decimal128", Arrow::PrimitiveArray(Int128).from_values([123_i128, 0_i128, -456_i128])
      .with_data_type(Arrow::DataType.decimal128(38, 2)).as(Arrow::ArrayBase)},
    {"decimal256", Arrow::PrimitiveArray(Arrow::I256).from_values([
      Arrow::I256.from_i128(123_i128), Arrow::I256.from_i128(0_i128), Arrow::I256.from_i128(-456_i128),
    ]).with_data_type(Arrow::DataType.decimal256(76, 2)).as(Arrow::ArrayBase)},
    {"date32", Arrow::PrimitiveArray(Int32).from_values([1_i32, 0_i32, 3_i32])
      .with_data_type(Arrow::DataType.date32).as(Arrow::ArrayBase)},
    {"date64", Arrow::PrimitiveArray(Int64).from_values([86_400_000_i64, 0_i64, 259_200_000_i64])
      .with_data_type(Arrow::DataType.date64).as(Arrow::ArrayBase)},
    {"time32", Arrow::PrimitiveArray(Int32).from_values([1_i32, 0_i32, 3_i32])
      .with_data_type(Arrow::DataType.time32(Arrow::TimeUnit::Second)).as(Arrow::ArrayBase)},
    {"time64", Arrow::PrimitiveArray(Int64).from_values([1_i64, 0_i64, 3_i64])
      .with_data_type(Arrow::DataType.time64(Arrow::TimeUnit::Nanosecond)).as(Arrow::ArrayBase)},
    {"timestamp", Arrow::PrimitiveArray(Int64).from_values([1_i64, 0_i64, 3_i64])
      .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Second)).as(Arrow::ArrayBase)},
    {"timestamp_tz", Arrow::PrimitiveArray(Int64).from_values([1_000_i64, 0_i64, 3_000_i64])
      .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "America/New_York"))
      .as(Arrow::ArrayBase)},
    {"duration", Arrow::PrimitiveArray(Int64).from_values([1_i64, 0_i64, 3_i64])
      .with_data_type(Arrow::DataType.duration(Arrow::TimeUnit::Millisecond)).as(Arrow::ArrayBase)},
    {"interval", Arrow::PrimitiveArray(Int32).from_values([1_i32, 0_i32, 3_i32])
      .with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::YearMonth)).as(Arrow::ArrayBase)},
    {"list", Arrow::ListArray.from_iter_primitive(Int64, [
      [1_i64] of Int64?, nil, [3_i64] of Int64?,
    ] of Array(Int64?)?).as(Arrow::ArrayBase)},
    {"large_list", Arrow::LargeListArray.from_iter_primitive(Int64, [
      [1_i64] of Int64?, nil, [3_i64] of Int64?,
    ] of Array(Int64?)?).as(Arrow::ArrayBase)},
    {"fixed_size_list", Arrow::FixedSizeListArray.from_iter_primitive(Int64, [
      [1_i64, 1_i64] of Int64?, [2_i64, nil] of Int64?, [3_i64, 3_i64] of Int64?,
    ] of Array(Int64?)?, 2).as(Arrow::ArrayBase)},
    {"list_view", Arrow::ListViewArray.try_new(
      list_field,
      Arrow::ScalarBuffer(Int32).from([0_i32, 1_i32, 3_i32]),
      Arrow::ScalarBuffer(Int32).from([1_i32, 2_i32, 0_i32]),
      Arrow::Int64Array.from_values([1_i64, 2_i64, 2_i64, 4_i64]).as(Arrow::ArrayBase),
    ).as(Arrow::ArrayBase)},
    {"large_list_view", Arrow::LargeListViewArray.try_new(
      list_field,
      Arrow::ScalarBuffer(Int64).from([0_i64, 1_i64, 3_i64]),
      Arrow::ScalarBuffer(Int64).from([1_i64, 2_i64, 0_i64]),
      Arrow::Int64Array.from_values([1_i64, 2_i64, 2_i64, 4_i64]).as(Arrow::ArrayBase),
    ).as(Arrow::ArrayBase)},
    {"struct", Arrow::StructArray.new(
      Arrow::Fields.new([Arrow::Field.new("x", Arrow::DataType.int64, true)]),
      [Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64]).as(Arrow::ArrayBase)],
    ).as(Arrow::ArrayBase)},
    {"map", Arrow::MapArray.from_vec_of_maps(
      [map_first, nil, map_second] of Array(Tuple(String, Int64?))?, false
    ).as(Arrow::ArrayBase)},
    {"dictionary", Arrow::DictionaryArray(Int32).new(
      Arrow::PrimitiveArray(Int32).from_values([0_i32, 0_i32, 1_i32]),
      Arrow::StringArray.from_values(["a", "b"]).as(Arrow::ArrayBase),
    ).as(Arrow::ArrayBase)},
    {"run_end", Arrow::RunArray(Int32).try_new(
      Arrow::PrimitiveArray(Int32).from_values([2_i32, 3_i32]),
      Arrow::PrimitiveArray(Int64).from_nullable([5_i64, nil]),
    ).as(Arrow::ArrayBase)},
    {"null", Arrow::NullArray.new(3).as(Arrow::ArrayBase)},
  ]
end

describe "Values materialization" do
  it "reads every dtype branch, whole and one index at a time" do
    materialization_cases.each do |(label, array)|
      values = Prism::Values.extract(array)
      values.size.should eq(array.len), "#{label} length"

      array.len.times do |index|
        Prism::Values.extract_at(array, index).inspect
          .should eq(values[index].inspect), "#{label} at #{index}"
      end
    end
  end

  it "materializes the numeric and decimal scalars" do
    cases = materialization_cases.to_h

    Prism::Values.extract(cases["int64"]).should eq([1_i64, nil, 3_i64])
    Prism::Values.extract(cases["uint64"]).should eq([1_u64, nil, 3_u64])
    Prism::Values.extract(cases["float64"]).should eq([1.5, nil, 3.5])
    Prism::Values.extract(cases["boolean"]).should eq([true, nil, false])

    [cases["decimal32"], cases["decimal64"], cases["decimal128"], cases["decimal256"]].each do |array|
      Prism::Values.extract(array).should eq([
        BigDecimal.new("1.23"), BigDecimal.new("0.00"), BigDecimal.new("-4.56"),
      ])
    end
  end

  it "keeps a Float16 as its bit pattern rather than widening it" do
    array = materialization_cases.to_h["float16"]

    values = Prism::Values.extract(array)
    values[0].should be_a(Arrow::Float16)
    values[0].as(Arrow::Float16).to_f32.should eq(1.5_f32)
    values[1].as(Arrow::Float16).bits.should eq(Arrow::Float16::NAN.bits)
    values[2].as(Arrow::Float16).to_f32.should eq(-2.25_f32)
  end

  it "materializes the temporal scalars in their units" do
    cases = materialization_cases.to_h

    Prism::Values.extract(cases["date32"]).should eq([Time.unix(86_400), Time.unix(0), Time.unix(259_200)])
    Prism::Values.extract(cases["date64"]).should eq([Time.unix(86_400), Time.unix(0), Time.unix(259_200)])
    Prism::Values.extract(cases["time32"]).should eq([Time.unix(1), Time.unix(0), Time.unix(3)])
    Prism::Values.extract(cases["time64"]).should eq([
      Time.unix_ns(1), Time.unix(0), Time.unix_ns(3),
    ])
    Prism::Values.extract(cases["timestamp"]).should eq([Time.unix(1), Time.unix(0), Time.unix(3)])
    Prism::Values.extract(cases["duration"]).should eq([
      Time::Span.new(nanoseconds: 1_000_000), Time::Span.zero, Time::Span.new(nanoseconds: 3_000_000),
    ])
    Prism::Values.extract(cases["interval"]).should eq([
      Arrow::IntervalValue.new(1, 0, 0), Arrow::IntervalValue.new(0, 0, 0),
      Arrow::IntervalValue.new(3, 0, 0),
    ])
  end

  it "materializes a zoned timestamp as its UTC instant" do
    # The zone is dtype metadata; `Value` has no zone-carrying time. Both zones
    # name the same instant, so they materialize identically.
    zoned = materialization_cases.to_h["timestamp_tz"]
    values = Prism::Values.extract(zoned)

    values.should eq([Time.unix_ms(1_000), Time.unix(0), Time.unix_ms(3_000)])
    zoned.data_type.timezone.should eq("America/New_York")
  end

  it "materializes the string and binary layouts" do
    cases = materialization_cases.to_h

    Prism::Values.extract(cases["utf8"]).should eq(["a", nil, "c"])
    Prism::Values.extract(cases["large_utf8"]).should eq(["a", nil, "c"])
    Prism::Values.extract(cases["utf8_view"]).should eq(["a", nil, "c"])
    Prism::Values.extract(cases["binary"]).should eq([Bytes[1], nil, Bytes[3]])
    Prism::Values.extract(cases["large_binary"]).should eq([Bytes[1], nil, Bytes[3]])
    Prism::Values.extract(cases["binary_view"]).should eq([Bytes[1], nil, Bytes[3]])
    Prism::Values.extract(cases["fixed_size_binary"]).should eq([Bytes[1, 1], nil, Bytes[3, 3]])
  end

  it "materializes the nested and encoded shapes" do
    cases = materialization_cases.to_h

    Prism::Values.extract(cases["list"]).should eq([
      [1_i64.as(Prism::Value)].as(Prism::Value), nil.as(Prism::Value),
      [3_i64.as(Prism::Value)].as(Prism::Value),
    ])
    Prism::Values.extract(cases["large_list"]).should eq(
      Prism::Values.extract(cases["list"]),
    )
    Prism::Values.extract(cases["fixed_size_list"]).should eq([
      [1_i64.as(Prism::Value), 1_i64.as(Prism::Value)].as(Prism::Value),
      [2_i64.as(Prism::Value), nil.as(Prism::Value)].as(Prism::Value),
      [3_i64.as(Prism::Value), 3_i64.as(Prism::Value)].as(Prism::Value),
    ])
    Prism::Values.extract(cases["list_view"]).should eq([
      [1_i64.as(Prism::Value)].as(Prism::Value),
      [2_i64.as(Prism::Value), 2_i64.as(Prism::Value)].as(Prism::Value),
      ([] of Prism::Value).as(Prism::Value),
    ])
    Prism::Values.extract(cases["large_list_view"]).should eq(
      Prism::Values.extract(cases["list_view"]),
    )
    Prism::Values.extract(cases["struct"]).should eq([
      {"x" => 1_i64} of String => Prism::Value,
      {"x" => nil} of String => Prism::Value,
      {"x" => 3_i64} of String => Prism::Value,
    ])
    Prism::Values.extract(cases["map"]).should eq([
      {"a" => 1_i64} of Prism::Value => Prism::Value,
      nil.as(Prism::Value),
      {"b" => 2_i64} of Prism::Value => Prism::Value,
    ])
    Prism::Values.extract(cases["dictionary"]).should eq(["a", "a", "b"])
    Prism::Values.extract(cases["run_end"]).should eq([5_i64, 5_i64, nil])
    Prism::Values.extract(cases["null"]).should eq([nil, nil, nil])
  end

  it "reads a slice exactly like the same rows of the whole column" do
    materialization_cases.each do |(label, array)|
      whole = Prism::Values.extract(array)
      sliced = array.slice(1, 2)

      Prism::Values.extract(sliced).map(&.inspect)
        .should eq(whole[1, 2].map(&.inspect)), "#{label} slice"
      Prism::Values.extract_at(sliced, 0).inspect
        .should eq(whole[1].inspect), "#{label} slice[0]"
      Prism::Values.extract_at(sliced, 1).inspect
        .should eq(whole[2].inspect), "#{label} slice[1]"
    end
  end

  it "materializes chunked columns chunk by chunk" do
    # Dictionary chunks may carry different dictionaries; the logical values, not
    # the codes, must come out.
    dictionary = Prism::Series.new("d", [
      Arrow::DictionaryArray(Int32).new(
        Arrow::PrimitiveArray(Int32).from_values([0_i32, 1_i32]),
        Arrow::StringArray.from_values(["a", "b"]).as(Arrow::ArrayBase),
      ).as(Arrow::ArrayBase),
      Arrow::DictionaryArray(Int32).new(
        Arrow::PrimitiveArray(Int32).from_values([0_i32, 1_i32]),
        Arrow::StringArray.from_values(["b", "c"]).as(Arrow::ArrayBase),
      ).as(Arrow::ArrayBase),
    ], Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.utf8))
    dictionary.to_a.should eq(["a", "b", "b", "c"])
    dictionary[2].should eq("b")

    lists = Prism::Series.new("L", [
      Arrow::ListArray.from_iter_primitive(Int64, [
        [1_i64] of Int64?, [2_i64] of Int64?,
      ] of Array(Int64?)?).as(Arrow::ArrayBase),
      Arrow::ListArray.from_iter_primitive(Int64, [
        [3_i64] of Int64?, nil,
      ] of Array(Int64?)?).as(Arrow::ArrayBase),
    ], Arrow::DataType.list(Arrow::Field.new("item", Arrow::DataType.int64, true)))
    lists.to_a.should eq([
      [1_i64.as(Prism::Value)].as(Prism::Value),
      [2_i64.as(Prism::Value)].as(Prism::Value),
      [3_i64.as(Prism::Value)].as(Prism::Value),
      nil.as(Prism::Value),
    ])
    lists[2].should eq([3_i64.as(Prism::Value)].as(Prism::Value))

    run_type = Arrow::DataType.run_end_encoded(
      Arrow::Field.new("run_ends", Arrow::DataType.int32, false),
      Arrow::Field.new("values", Arrow::DataType.int64, true),
    )
    run_end = Prism::Series.new("R", [
      Arrow::RunArray(Int32).try_new(
        Arrow::PrimitiveArray(Int32).from_values([2_i32]),
        Arrow::PrimitiveArray(Int64).from_values([5_i64]),
      ).as(Arrow::ArrayBase),
      Arrow::RunArray(Int32).try_new(
        Arrow::PrimitiveArray(Int32).from_values([2_i32]),
        Arrow::PrimitiveArray(Int64).from_nullable([nil]),
      ).as(Arrow::ArrayBase),
    ], run_type)
    run_end.to_a.should eq([5_i64, 5_i64, nil, nil])
    run_end[3].should be_nil
  end

  it "refuses a temporal dtype whose unit Arrow does not define for it" do
    # Arrow defines `Time64` as microsecond/nanosecond only (and `Time32` as
    # second/millisecond); `arrow-cr` still builds the malformed dtype, and
    # materializing it used to answer null for every non-null cell.
    malformed = Arrow::PrimitiveArray(Int64).from_values([1_i64])
      .with_data_type(Arrow::DataType.time64(Arrow::TimeUnit::Millisecond))
      .as(Arrow::ArrayBase)

    expect_raises(Prism::UnsupportedOperation, /Time64\(ms\)/) do
      Prism::Values.extract(malformed)
    end
    expect_raises(Prism::UnsupportedOperation, /Time64\(ms\)/) do
      Prism::Values.extract_at(malformed, 0)
    end

    # A null cell has nothing to convert, so it stays null rather than raising.
    nulls = Arrow::PrimitiveArray(Int64).from_nullable([nil])
      .with_data_type(Arrow::DataType.time64(Arrow::TimeUnit::Millisecond))
      .as(Arrow::ArrayBase)
    Prism::Values.extract(nulls).should eq([nil])
  end

  it "returns nil for a null, a negative index and one past the end" do
    ints = Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64]).as(Arrow::ArrayBase)

    Prism::Values.extract_at(ints, 1).should be_nil
    Prism::Values.extract_at(ints, -1).should be_nil
    Prism::Values.extract_at(ints, 3).should be_nil
    Prism::Values.extract_at(Arrow::NullArray.new(0).as(Arrow::ArrayBase), 0).should be_nil
  end
end
