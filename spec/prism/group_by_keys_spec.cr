require "../spec_helper"

include Prism::DSL

# One key column plus a payload, so every case reads the same shape: group by
# `k`, count `v`, and inspect the keys that come back.
private def key_frame(key : Arrow::ArrayBase, name = "k") : Prism::DataFrame
  Prism.from_columns({
    name => key,
    "v"  => Arrow::Int64Array.from_values((1..key.len).map { |i| i.to_i64 })
      .as(Arrow::ArrayBase),
  })
end

private def grouped(key : Arrow::ArrayBase, *, maintain_order = false) : Prism::DataFrame
  key_frame(key).group_by("k", maintain_order: maintain_order).aggregate(
    n: col("v").count,
  )
end

private def int64s(values : Array(Int64?)) : Arrow::ArrayBase
  Arrow::Int64Array.from_nullable(values).as(Arrow::ArrayBase)
end

private def int32_array(values : Array(Int32?)) : Arrow::ArrayBase
  Arrow::PrimitiveArray(Int32).from_nullable(values).as(Arrow::ArrayBase)
end

private def dict_of_strings(codes : Array(Int32?), values : Array(String)) : Arrow::ArrayBase
  Arrow::DictionaryArray(Int32).new(
    Arrow::PrimitiveArray(Int32).from_nullable(codes),
    Arrow::StringArray.from_values(values).as(Arrow::ArrayBase),
  ).as(Arrow::ArrayBase)
end

private def list_of(values : Array(Array(Int64?)?)) : Arrow::ArrayBase
  Arrow::ListArray.from_iter_primitive(Int64, values).as(Arrow::ArrayBase)
end

private def large_list_of(values : Array(Array(Int64?)?)) : Arrow::ArrayBase
  Arrow::LargeListArray.from_iter_primitive(Int64, values).as(Arrow::ArrayBase)
end

private def struct_of_x(values : Array(Int64?)) : Arrow::ArrayBase
  fields = Arrow::Fields.new([Arrow::Field.new("x", Arrow::DataType.int64, true)])
  Arrow::StructArray.new(
    fields,
    [Arrow::Int64Array.from_nullable(values).as(Arrow::ArrayBase)],
  ).as(Arrow::ArrayBase)
end

# The grouping key matrix: one key dtype at a time, nulls included, sorted, then
# the shapes that take a different path (multi-key, chunked, sliced, extreme).
describe "group_by keys" do
  it "groups every integer width, signed and unsigned" do
    signed = {
      "Int8"  => Arrow::PrimitiveArray(Int8).from_nullable([1_i8, 2_i8, 1_i8, nil]),
      "Int16" => Arrow::PrimitiveArray(Int16).from_nullable([1_i16, 2_i16, 1_i16, nil]),
      "Int32" => Arrow::PrimitiveArray(Int32).from_nullable([1_i32, 2_i32, 1_i32, nil]),
      "Int64" => Arrow::Int64Array.from_nullable([1_i64, 2_i64, 1_i64, nil]),
    }
    unsigned = {
      "UInt8"  => Arrow::PrimitiveArray(UInt8).from_nullable([1_u8, 2_u8, 1_u8, nil]),
      "UInt16" => Arrow::PrimitiveArray(UInt16).from_nullable([1_u16, 2_u16, 1_u16, nil]),
      "UInt32" => Arrow::PrimitiveArray(UInt32).from_nullable([1_u32, 2_u32, 1_u32, nil]),
      "UInt64" => Arrow::PrimitiveArray(UInt64).from_nullable([1_u64, 2_u64, 1_u64, nil]),
    }

    signed.each do |label, array|
      out = grouped(array.as(Arrow::ArrayBase))
      out["k"].to_a.should eq([nil, 1, 2]), "#{label} keys"
      out["n"].to_a.should eq([1_i64, 2_i64, 1_i64]), "#{label} counts"
      out["k"].dtype.should eq(array.data_type)
    end

    unsigned.each do |label, array|
      out = grouped(array.as(Arrow::ArrayBase))
      out["k"].to_a.should eq([nil, 1, 2]), "#{label} keys"
      out["n"].to_a.should eq([1_i64, 2_i64, 1_i64]), "#{label} counts"
    end
  end

  it "groups unsigned keys above Int64::MAX without collapsing them" do
    big = 18_446_744_073_709_551_615_u64
    above = 9_223_372_036_854_775_808_u64
    key = Arrow::PrimitiveArray(UInt64)
      .from_values([0_u64, above, big, above]).as(Arrow::ArrayBase)

    out = grouped(key)
    out["k"].to_a.should eq([0_u64, above, big])
    out["n"].to_a.should eq([1_i64, 2_i64, 1_i64])
  end

  it "groups Int64 extremes distinctly" do
    out = grouped(int64s([Int64::MIN, Int64::MAX, Int64::MIN, 0_i64]))
    out["k"].to_a.should eq([Int64::MIN, 0_i64, Int64::MAX])
    out["n"].to_a.should eq([2_i64, 1_i64, 1_i64])
  end

  it "groups float keys by value, in Arrow's total order" do
    key = Arrow::PrimitiveArray(Float32)
      .from_nullable([1.0_f32, 2.0_f32, 1.0_f32, nil]).as(Arrow::ArrayBase)

    out = grouped(key)
    out["k"].to_a.should eq([nil, 1.0_f32, 2.0_f32])
    out["n"].to_a.should eq([1_i64, 2_i64, 1_i64])

    floats = grouped(Arrow::Float64Array.from_values([-0.0, 0.0, Float64::NAN, 1.0]).as(Arrow::ArrayBase))
    floats["k"].to_a.size.should eq(3) # -0.0/0.0 and every NaN share a group
    floats["n"].to_a.should eq([2_i64, 1_i64, 1_i64])
    floats["k"].to_a[0].should eq(0.0)
    floats["k"].to_a.last.as(Float64).nan?.should be_true
  end

  it "groups boolean keys false before true, with the null group first" do
    key = Arrow::BooleanArray.from_nullable([true, false, true, nil, false]).as(Arrow::ArrayBase)

    out = grouped(key)
    out["k"].to_a.should eq([nil, false, true])
    out["n"].to_a.should eq([1_i64, 2_i64, 2_i64])
  end

  it "groups every string layout" do
    short = grouped(Arrow::StringArray.from_nullable(["a", "b", "a", nil, "B"]).as(Arrow::ArrayBase))
    short["k"].to_a.should eq([nil, "B", "a", "b"])
    short["n"].to_a.should eq([1_i64, 1_i64, 2_i64, 1_i64])

    long = grouped(Arrow::LargeStringArray.from_nullable(["a", "b", "a", nil, "B"]).as(Arrow::ArrayBase))
    long["k"].to_a.should eq([nil, "B", "a", "b"])

    view = grouped(Arrow::StringViewArray.new(["a", "b", "a"] of String?).as(Arrow::ArrayBase))
    view["k"].to_a.should eq(["a", "b"])
    view["n"].to_a.should eq([2_i64, 1_i64])
  end

  it "keeps an empty string distinct from a null key" do
    out = grouped(Arrow::StringArray.from_nullable(["", nil, "", nil]).as(Arrow::ArrayBase))
    out["k"].to_a.should eq([nil, ""])
    out["n"].to_a.should eq([2_i64, 2_i64])
  end

  it "groups every binary layout" do
    binary = grouped(Arrow::BinaryArray.from_nullable([Bytes[1], Bytes[2], Bytes[1], nil]).as(Arrow::ArrayBase))
    binary["k"].to_a.should eq([nil, Bytes[1], Bytes[2]])
    binary["n"].to_a.should eq([1_i64, 2_i64, 1_i64])

    large = grouped(Arrow::LargeBinaryArray.from_nullable([Bytes[1], Bytes[2], Bytes[1]]).as(Arrow::ArrayBase))
    large["k"].to_a.should eq([Bytes[1], Bytes[2]])

    view = grouped(Arrow::BinaryViewArray.new([Bytes[1, 0], Bytes[1], Bytes[1, 0]] of Bytes?).as(Arrow::ArrayBase))
    view["k"].to_a.should eq([Bytes[1], Bytes[1, 0]])
    view["n"].to_a.should eq([1_i64, 2_i64])

    fixed = Arrow::FixedSizeBinaryArray.new([Bytes[1, 2], Bytes[1, 2], Bytes[3, 4]] of Bytes?)
    fixed_out = grouped(fixed.as(Arrow::ArrayBase))
    fixed_out["k"].to_a.should eq([Bytes[1, 2], Bytes[3, 4]])
    fixed_out["n"].to_a.should eq([2_i64, 1_i64])
  end

  it "groups temporal keys, before and after the epoch" do
    date = Arrow::PrimitiveArray(Int32).from_nullable([1_i32, 2_i32, 1_i32, nil])
      .with_data_type(Arrow::DataType.date32).as(Arrow::ArrayBase)
    out = grouped(date)
    out["k"].to_a.should eq([nil, Time.unix(86_400), Time.unix(172_800)])
    out["n"].to_a.should eq([1_i64, 2_i64, 1_i64])

    time64 = Arrow::PrimitiveArray(Int64).from_values([1_i64, 2_i64, 1_i64])
      .with_data_type(Arrow::DataType.time64(Arrow::TimeUnit::Microsecond)).as(Arrow::ArrayBase)
    grouped(time64)["n"].to_a.should eq([2_i64, 1_i64])

    stamps = Arrow::PrimitiveArray(Int64).from_values([-1_i64, 1_i64, -1_i64])
      .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Second)).as(Arrow::ArrayBase)
    epochs = grouped(stamps)
    epochs["k"].to_a.should eq([Time.unix(-1), Time.unix(1)])
    epochs["n"].to_a.should eq([2_i64, 1_i64])

    zoned = Arrow::PrimitiveArray(Int64).from_values([1_i64, 2_i64, 1_i64])
      .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "UTC"))
      .as(Arrow::ArrayBase)
    grouped(zoned)["n"].to_a.should eq([2_i64, 1_i64])

    duration = Arrow::PrimitiveArray(Int64).from_values([-2_i64, 2_i64, -2_i64])
      .with_data_type(Arrow::DataType.duration(Arrow::TimeUnit::Millisecond)).as(Arrow::ArrayBase)
    grouped(duration)["n"].to_a.should eq([2_i64, 1_i64])
  end

  it "groups decimal, interval and dictionary keys" do
    decimal = Arrow::PrimitiveArray(Int128).from_nullable([-100_i128, 100_i128, -100_i128, nil])
      .with_data_type(Arrow::DataType.decimal128(10, 2)).as(Arrow::ArrayBase)
    decimals = grouped(decimal)
    decimals["n"].to_a.should eq([1_i64, 2_i64, 1_i64])
    decimals["k"].to_a.should eq([nil, -1.0, 1.0])

    months = Arrow::PrimitiveArray(Int32).from_values([1_i32, 2_i32, 1_i32])
      .with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::YearMonth)).as(Arrow::ArrayBase)
    grouped(months)["n"].to_a.should eq([2_i64, 1_i64])

    # A dictionary whose physical order disagrees with its logical order: the
    # output must be value-ordered, like `sort_by` on the same column.
    reversed = dict_of_strings([0_i32, 1_i32, 0_i32, 1_i32], ["b", "a"])
    reversed_out = grouped(reversed)
    reversed_out["k"].to_a.should eq(["a", "b"])
    reversed_out["n"].to_a.should eq([2_i64, 2_i64])

    with_null = grouped(dict_of_strings([1_i32, 0_i32, nil, 1_i32], ["a", "b"]))
    with_null["k"].to_a.should eq([nil, "a", "b"])
    with_null["n"].to_a.should eq([1_i64, 1_i64, 2_i64])
  end

  it "groups list, large-list, fixed-size-list and struct keys" do
    list = grouped(list_of([
      [1_i64, 2_i64] of Int64?,
      [1_i64, 2_i64] of Int64?,
      [3_i64] of Int64?,
      nil,
    ] of Array(Int64?)?))
    list["k"].to_a.should eq([nil, [1_i64, 2_i64], [3_i64]])
    list["n"].to_a.should eq([1_i64, 2_i64, 1_i64])

    large = grouped(large_list_of([
      [1_i64] of Int64?,
      [1_i64] of Int64?,
      [2_i64] of Int64?,
    ] of Array(Int64?)?))
    large["k"].to_a.should eq([[1_i64], [2_i64]])
    large["n"].to_a.should eq([2_i64, 1_i64])

    fixed = Arrow::FixedSizeListArray.from_iter_primitive(Int64, [
      [1_i64, 2_i64] of Int64?,
      [3_i64, 4_i64] of Int64?,
      [1_i64, 2_i64] of Int64?,
    ] of Array(Int64?)?, 2)
    fixed_out = grouped(fixed.as(Arrow::ArrayBase))
    fixed_out["k"].to_a.should eq([[1_i64, 2_i64], [3_i64, 4_i64]])
    fixed_out["n"].to_a.should eq([2_i64, 1_i64])

    # A struct key sorts by field, and a null field sorts first like any null.
    structs = grouped(struct_of_x([1_i64, nil, 1_i64]))
    structs["k"].to_a.should eq([{"x" => nil}, {"x" => 1_i64}])
    structs["n"].to_a.should eq([1_i64, 2_i64])
  end

  it "groups map and all-null keys" do
    first = [{"a", 1_i64.as(Int64?)}] of Tuple(String, Int64?)
    second = [{"b", 2_i64.as(Int64?)}] of Tuple(String, Int64?)
    maps = Arrow::MapArray.from_vec_of_maps(
      [first, first, second] of Array(Tuple(String, Int64?))?, false
    ).as(Arrow::ArrayBase)
    map_out = grouped(maps)
    map_out["k"].to_a.should eq([{"a" => 1_i64}, {"b" => 2_i64}])
    map_out["n"].to_a.should eq([2_i64, 1_i64])

    nulls = grouped(Arrow::NullArray.new(2).as(Arrow::ArrayBase))
    nulls["k"].to_a.should eq([nil])
    nulls["n"].to_a.should eq([2_i64])
  end

  it "groups a chunked key, keeping chunk boundaries out of the result" do
    schema = Arrow::Schema.new([
      Arrow::Field.new("k", Arrow::DataType.int64, true),
      Arrow::Field.new("v", Arrow::DataType.int64, false),
    ])
    batches = [
      Arrow::RecordBatch.try_new(schema, [
        int64s([1_i64, 2_i64]),
        Arrow::Int64Array.from_values([1_i64, 2_i64]).as(Arrow::ArrayBase),
      ]),
      Arrow::RecordBatch.try_new(schema, [
        int64s([1_i64, nil]),
        Arrow::Int64Array.from_values([3_i64, 4_i64]).as(Arrow::ArrayBase),
      ]),
    ]
    out = Prism::DataFrame.new(schema, batches)
      .group_by("k", maintain_order: true).aggregate(n: col("v").count)

    out["k"].to_a.should eq([1_i64, 2_i64, nil])
    out["n"].to_a.should eq([2_i64, 1_i64, 1_i64])
    out["n"].chunks.size.should eq(1)
  end

  it "unifies chunked dictionaries that disagree on their values" do
    schema = Arrow::Schema.new([
      Arrow::Field.new(
        "k",
        Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.utf8),
        true,
      ),
      Arrow::Field.new("v", Arrow::DataType.int64, false),
    ])
    first = Arrow::DictionaryArray(Int32).new(
      Arrow::PrimitiveArray(Int32).from_values([0_i32, 1_i32]),
      Arrow::StringArray.from_values(["a", "b"]).as(Arrow::ArrayBase),
    )
    second = Arrow::DictionaryArray(Int32).new(
      Arrow::PrimitiveArray(Int32).from_values([0_i32, 1_i32]),
      Arrow::StringArray.from_values(["b", "c"]).as(Arrow::ArrayBase),
    )
    batches = [
      Arrow::RecordBatch.try_new(schema, [
        first.as(Arrow::ArrayBase),
        int64s([1_i64, 2_i64]),
      ]),
      Arrow::RecordBatch.try_new(schema, [
        second.as(Arrow::ArrayBase),
        int64s([3_i64, 4_i64]),
      ]),
    ]
    out = Prism::DataFrame.new(schema, batches)
      .group_by("k", maintain_order: false).aggregate(n: col("v").count)

    out["k"].to_a.should eq(["a", "b", "c"])
    out["n"].to_a.should eq([1_i64, 2_i64, 1_i64])
  end

  it "groups multiple keys of mixed scalar and variable-length dtypes" do
    frame = Prism.from_columns({
      "i" => int32_array([1_i32, 1_i32, 2_i32, 2_i32, 1_i32]),
      "s" => Arrow::StringArray.from_nullable(["x", "y", "x", nil, "x"]).as(Arrow::ArrayBase),
      "v" => int64s([1_i64, 2_i64, 3_i64, 4_i64, 5_i64]),
    })
    out = frame.group_by("i", "s", maintain_order: true).aggregate(n: col("v").count)
    out["i"].to_a.should eq([1_i32, 1_i32, 2_i32, 2_i32])
    out["s"].to_a.should eq(["x", "y", "x", nil])
    out["n"].to_a.should eq([2_i64, 1_i64, 1_i64, 1_i64])

    two_lists = Prism.from_columns({
      "a" => list_of([[1_i64] of Int64?, [1_i64] of Int64?, [2_i64] of Int64?] of Array(Int64?)?),
      "b" => list_of([[1_i64] of Int64?, [2_i64] of Int64?, [1_i64] of Int64?] of Array(Int64?)?),
      "v" => int64s([1_i64, 2_i64, 3_i64]),
    })
    lists_out = two_lists.group_by("a", "b", maintain_order: false).aggregate(n: col("v").count)
    lists_out["a"].to_a.should eq([[1_i64], [1_i64], [2_i64]])
    lists_out["b"].to_a.should eq([[1_i64], [2_i64], [1_i64]])
    lists_out["n"].to_a.should eq([1_i64, 1_i64, 1_i64])

    dictionary = Prism.from_columns({
      "d" => dict_of_strings([0_i32, 1_i32, 0_i32], ["a", "b"]),
      "s" => Arrow::StringArray.from_values(["x", "x", "y"]).as(Arrow::ArrayBase),
      "v" => int64s([1_i64, 2_i64, 3_i64]),
    })
    dict_out = dictionary.group_by("d", "s", maintain_order: false).aggregate(n: col("v").count)
    dict_out["d"].to_a.should eq(["a", "a", "b"])
    dict_out["s"].to_a.should eq(["x", "y", "x"])
  end

  it "applies null_keys per key on a multi-key frame" do
    frame = Prism.from_columns({
      "a" => int32_array([1_i32, nil, 1_i32, nil]),
      "b" => Arrow::StringArray.from_nullable(["x", "y", nil, nil]).as(Arrow::ArrayBase),
      "v" => int64s([1_i64, 2_i64, 3_i64, 4_i64]),
    })

    first = frame.group_by("a", "b", null_keys: :first, maintain_order: false).aggregate(n: col("v").count)
    first["a"].to_a.should eq([nil, nil, 1_i32, 1_i32])
    first["b"].to_a.should eq([nil, "y", nil, "x"])

    last = frame.group_by("a", "b", null_keys: :last, maintain_order: false).aggregate(n: col("v").count)
    last["a"].to_a.should eq([1_i32, 1_i32, nil, nil])
    last["b"].to_a.should eq(["x", nil, "y", nil])

    dropped = frame.group_by("a", "b", null_keys: :drop, maintain_order: false).aggregate(n: col("v").count)
    dropped["a"].to_a.should eq([1_i32])
    dropped["b"].to_a.should eq(["x"])
    dropped.schema.fields.all?(&.nullable?).should be_false
  end

  it "keeps discovery order for a key the sort would reorder" do
    # `b` before `a` in the data, and 1_000 groups so the sort/permute path runs
    # for real rather than degenerating.
    frame = Prism.from_columns({
      "k" => Arrow::PrimitiveArray(Int32)
        .from_values(Array(Int32).new(5_000) { |i| (i * 7_919) % 1_000 })
        .as(Arrow::ArrayBase),
      "v" => int64s(Array(Int64?).new(5_000) { 1_i64 }),
    })

    out = frame.group_by("k", maintain_order: true).aggregate(n: col("v").count)
    keys = out["k"].to_a.map(&.as(Int32))
    first_seen = [] of Int32
    Array(Int32).new(5_000) { |i| (i * 7_919) % 1_000 }.each do |key|
      first_seen << key unless first_seen.includes?(key)
    end

    keys.should eq(first_seen)
    out["n"].to_a.all? { |count| count == 5_i64 }.should be_true
  end

  it "groups a sliced key without reading past the slice" do
    frame = Prism.from_columns({
      "k" => Arrow::StringArray.from_values(["z", "a", "b", "a"]).as(Arrow::ArrayBase),
      "v" => int64s([1_i64, 2_i64, 3_i64, 4_i64]),
    }).slice(1, 3)

    out = frame.group_by("k", maintain_order: false).aggregate(n: col("v").count)
    out["k"].to_a.should eq(["a", "b"])
    out["n"].to_a.should eq([2_i64, 1_i64])
  end

  it "names the frame's columns when a key or an operand is missing" do
    frame = Prism.from_columns({
      "k" => int64s([1_i64, 1_i64, 2_i64]),
      "v" => int64s([1_i64, 2_i64, 3_i64]),
      "w" => int64s([1_i64, 2_i64, 3_i64]),
    })

    # Pruning must not decide this: the pruned frame would report only the
    # columns the aggregate happened to read.
    expect_raises(Prism::ColumnNotFound, /"nope" not found \(available: k, v, w\)/) do
      frame.group_by("nope").aggregate(n: col("v").count)
    end
    expect_raises(Prism::ColumnNotFound, /available: k, v, w/) do
      frame.group_by("k").aggregate(n: col("nope").count)
    end
    expect_raises(Prism::ColumnNotFound, /available: k, v, w/) do
      frame.group_by("k").aggregate(n: col("nope").count, s: col("w").sum)
    end
  end

  it "groups a key the lazy planner prunes around" do
    frame = Prism.from_columns({
      "k"      => Arrow::StringArray.from_values(["b", "a", "b"]).as(Arrow::ArrayBase),
      "v"      => int64s([1_i64, 2_i64, 3_i64]),
      "unused" => int64s([9_i64, 9_i64, 9_i64]),
    })

    out = frame.lazy.group_by("k", maintain_order: false)
      .aggregate(n: col("v").count).collect
    out["k"].to_a.should eq(["a", "b"])
    out["n"].to_a.should eq([1_i64, 2_i64])
    out.column_names.should eq(["k", "n"])
  end
end
