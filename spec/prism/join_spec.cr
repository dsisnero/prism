require "../spec_helper"

include Prism::DSL

private def join_left_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    id:    Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64]),
    name:  Arrow::StringArray.from_values(["a", "b", "c", "d"]),
    score: Arrow::Float64Array.from_values([1.0, 2.0, 3.0, 4.0]),
  })
end

# Right side repeats id 3, so joins must expand many-to-many.
private def join_right_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    id:    Arrow::Int64Array.from_values([2_i64, 3_i64, 3_i64, 5_i64]),
    label: Arrow::StringArray.from_values(["x", "y", "z", "w"]),
  })
end

private def join_left : Prism::DataFrame
  Prism.from_arrow(join_left_batch)
end

private def join_right : Prism::DataFrame
  Prism.from_arrow(join_right_batch)
end

describe Prism::DataFrame do
  describe "#join" do
    it "inner joins on a key" do
      joined = join_left.join(join_right, on: "id")

      joined.column_names.should eq(["id", "name", "score", "label"])
      joined.row_count.should eq(3)
      joined["id"].to_a.should eq([2_i64, 3_i64, 3_i64])
      joined["label"].to_a.should eq(["x", "y", "z"])
    end

    it "left joins, filling the right side with nulls" do
      joined = join_left.join(join_right, on: "id", how: :left)

      joined.row_count.should eq(5)
      joined["id"].to_a.should eq([1_i64, 2_i64, 3_i64, 3_i64, 4_i64])
      joined["label"].to_a.should eq([nil, "x", "y", "z", nil])
      joined.schema.field_with_name("label").nullable?.should be_true
    end

    it "right joins, filling the left side with nulls" do
      joined = join_left.join(join_right, on: "id", how: :right)

      joined.row_count.should eq(4)
      joined["id"].to_a.should eq([2_i64, 3_i64, 3_i64, 5_i64])
      joined["name"].to_a.should eq(["b", "c", "c", nil])
    end

    it "full joins both sides, keeping the right key column uncoalesced" do
      joined = join_left.join(join_right, on: "id", how: :full)

      joined.column_names.should eq(["id", "name", "score", "id_right", "label"])
      joined.row_count.should eq(6)
      joined["label"].to_a.should eq([nil, "x", "y", "z", nil, "w"])
      joined["id_right"].to_a.should eq([nil, 2_i64, 3_i64, 3_i64, nil, 5_i64])
    end

    it "coalesces the key column for a full join when asked" do
      joined = join_left.join(
        join_right,
        on: "id",
        how: :full,
        coalesce: true,
      )

      joined.column_names.should eq(["id", "name", "score", "label"])
      joined["id"].to_a.should eq([1_i64, 2_i64, 3_i64, 3_i64, 4_i64, 5_i64])
    end

    it "semi joins keep matching left rows only, with left columns only" do
      joined = join_left.join(join_right, on: "id", how: :semi)

      joined.column_names.should eq(["id", "name", "score"])
      joined["id"].to_a.should eq([2_i64, 3_i64])
    end

    it "anti joins keep non-matching left rows" do
      joined = join_left.join(join_right, on: "id", how: :anti)

      joined.column_names.should eq(["id", "name", "score"])
      joined["id"].to_a.should eq([1_i64, 4_i64])
    end

    it "keeps null keys unmatched, like SQL" do
      left = Prism.from_columns({id: Arrow::Int64Array.from_nullable([1_i64, nil])})
      right = Prism.from_columns({id: Arrow::Int64Array.from_nullable([nil, 1_i64])})

      left.join(right, on: "id")["id"].to_a.should eq([1_i64])

      with_nulls = left.join(right, on: "id", nulls_equal: true)
      with_nulls.row_count.should eq(2)
    end

    it "treats a null in any key of a composite join as unmatched" do
      left = Prism.from_columns({
        a: Arrow::Int64Array.from_values([1_i64, 1_i64]),
        b: Arrow::StringArray.from_nullable(["x", nil]),
      })
      right = Prism.from_columns({
        a: Arrow::Int64Array.from_values([1_i64, 1_i64]),
        b: Arrow::StringArray.from_nullable(["x", nil]),
      })

      left.join(right, on: ["a", "b"]).row_count.should eq(1)
      left.join(right, on: ["a", "b"], nulls_equal: true).row_count.should eq(2)
    end

    it "matches NaN keys, which the value-keyed path could not" do
      left = Prism.from_columns({
        f: Arrow::Float64Array.from_values([Float64::NAN, 1.0]),
      })
      right = Prism.from_columns({
        f: Arrow::Float64Array.from_values([Float64::NAN]),
      })

      joined = left.join(right, on: "f")

      joined.row_count.should eq(1)
      joined["f"].to_a.first.as(Float64).nan?.should be_true
    end

    it "matches signed zero keys, because -0.0 == 0.0" do
      left = Prism.from_columns({f: Arrow::Float64Array.from_values([0.0])})
      right = Prism.from_columns({f: Arrow::Float64Array.from_values([-0.0])})

      left.join(right, on: "f").row_count.should eq(1)
    end

    it "matches NaN keys across payloads" do
      signaling_nan = 0x7FF0_0000_0000_0001_u64.unsafe_as(Float64)

      left = Prism.from_columns({
        f: Arrow::Float64Array.from_values([Float64::NAN]),
      })
      right = Prism.from_columns({
        f: Arrow::Float64Array.from_values([signaling_nan]),
      })

      left.join(right, on: "f").row_count.should eq(1)
    end

    it "joins dictionary-encoded keys by value, not by key index" do
      # The two dictionaries intern their values in opposite orders.
      left_keys = Arrow::DictionaryArray(Int32)
        .from_values(["east", "west"])
        .as(Arrow::ArrayBase)
      right_keys = Arrow::DictionaryArray(Int32)
        .from_values(["west", "east", "west"])
        .as(Arrow::ArrayBase)

      left = Prism.from_columns({
        region: left_keys,
        l:      Arrow::Int64Array.from_values([1_i64, 2_i64]),
      })
      right = Prism.from_columns({
        region: right_keys,
        r:      Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64]),
      })

      joined = left.join(right, on: "region")

      joined["l"].to_a.should eq([1_i64, 2_i64, 2_i64])
      joined["r"].to_a.should eq([20_i64, 10_i64, 30_i64])
    end

    it "coalesces differently named keys, dropping the right key column" do
      users = Prism.from_columns({
        user_id: Arrow::Int64Array.from_values([10_i64, 20_i64]),
        name:    Arrow::StringArray.from_values(["ann", "bob"]),
      })
      orders = Prism.from_columns({
        id:     Arrow::Int64Array.from_values([10_i64]),
        amount: Arrow::Float64Array.from_values([5.0]),
      })

      # Polars keeps the left key column and drops the right one when coalescing,
      # whatever the right key is called; `coalesce: false` keeps both.
      joined = users.join(orders, left_on: "user_id", right_on: "id", how: :left)

      joined.column_names.should eq(["user_id", "name", "amount"])
      joined["user_id"].to_a.should eq([10_i64, 20_i64])
      joined["amount"].to_a.should eq([5.0, nil])

      kept = users.join(
        orders, left_on: "user_id", right_on: "id", how: :left, coalesce: false
      )
      kept.column_names.should eq(["user_id", "name", "id", "amount"])
      kept["user_id"].to_a.should eq([10_i64, 20_i64])
      kept["id"].to_a.should eq([10_i64, nil])
    end

    it "coalesces a full join on differently named keys into the left column" do
      users = Prism.from_columns({
        user_id: Arrow::Int64Array.from_values([10_i64, 20_i64]),
      })
      orders = Prism.from_columns({
        id:     Arrow::Int64Array.from_values([10_i64, 30_i64]),
        amount: Arrow::Int64Array.from_values([5_i64, 7_i64]),
      })

      joined = users.join(
        orders, left_on: "user_id", right_on: "id", how: :full, coalesce: true
      )

      joined.column_names.should eq(["user_id", "amount"])
      # The right-only key 30 lands in the left key column.
      joined["user_id"].to_a.should eq([10_i64, 20_i64, 30_i64])

      kept = users.join(
        orders, left_on: "user_id", right_on: "id", how: :full, coalesce: false
      )
      kept.column_names.should eq(["user_id", "id", "amount"])
      kept["id"].to_a.should eq([10_i64, nil, 30_i64])
    end

    it "keeps a right column that only shares a name with a left key" do
      left = Prism.from_columns({
        id:    Arrow::Int64Array.from_values([1_i64]),
        value: Arrow::Int64Array.from_values([10_i64]),
      })
      right = Prism.from_columns({
        rid: Arrow::Int64Array.from_values([1_i64]),
        id:  Arrow::Int64Array.from_values([99_i64]),
      })

      # `id` on the right is a payload, not the key, so coalescing the keys must
      # not drop it; it collides by name and takes the suffix.
      joined = left.join(right, left_on: "id", right_on: "rid")

      joined.column_names.should eq(["id", "value", "id_right"])
      joined["id"].to_a.should eq([1_i64])
      joined["id_right"].to_a.should eq([99_i64])
    end

    it "drops every right key of a differently named multi-key join" do
      left = Prism.from_columns({
        a:  Arrow::Int64Array.from_values([1_i64]),
        b:  Arrow::StringArray.from_values(["x"]),
        lv: Arrow::Int64Array.from_values([10_i64]),
      })
      right = Prism.from_columns({
        ra: Arrow::Int64Array.from_values([1_i64]),
        rb: Arrow::StringArray.from_values(["x"]),
        rv: Arrow::Int64Array.from_values([20_i64]),
      })

      joined = left.join(right, left_on: ["a", "b"], right_on: ["ra", "rb"])

      joined.column_names.should eq(["a", "b", "lv", "rv"])
      joined["rv"].to_a.should eq([20_i64])
    end

    it "plans the differently named coalesce the same way lazily" do
      users = Prism.from_columns({
        user_id: Arrow::Int64Array.from_values([10_i64, 20_i64]),
        name:    Arrow::StringArray.from_values(["ann", "bob"]),
      })
      orders = Prism.from_columns({
        id:     Arrow::Int64Array.from_values([10_i64]),
        amount: Arrow::Float64Array.from_values([5.0]),
      })

      lazy = users.lazy.join(orders.lazy, left_on: "user_id", right_on: "id", how: :left)
      eager = users.join(orders, left_on: "user_id", right_on: "id", how: :left)

      lazy.schema.should eq(eager.schema)
      lazy.collect.to_arrow.should eq(eager.to_arrow)
    end

    it "suffixes colliding non-key columns" do
      left = Prism.from_columns({
        id:    Arrow::Int64Array.from_values([1_i64]),
        value: Arrow::Int64Array.from_values([1_i64]),
      })
      right = Prism.from_columns({
        id:    Arrow::Int64Array.from_values([1_i64]),
        value: Arrow::Int64Array.from_values([2_i64]),
      })

      joined = left.join(right, on: "id")

      joined.column_names.should eq(["id", "value", "value_right"])
      joined["value_right"].to_a.should eq([2_i64])
    end

    it "honours a custom suffix" do
      left = Prism.from_columns({
        id:    Arrow::Int64Array.from_values([1_i64]),
        value: Arrow::Int64Array.from_values([1_i64]),
      })
      right = Prism.from_columns({
        id:    Arrow::Int64Array.from_values([1_i64]),
        value: Arrow::Int64Array.from_values([2_i64]),
      })

      left.join(right, on: "id", suffix: "_r").column_names
        .should eq(["id", "value", "value_r"])
    end

    it "joins on several keys" do
      left = Prism.from_columns({
        a: Arrow::Int64Array.from_values([1_i64, 1_i64, 2_i64]),
        b: Arrow::StringArray.from_values(["x", "y", "x"]),
        v: Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64]),
      })
      right = Prism.from_columns({
        a: Arrow::Int64Array.from_values([1_i64, 1_i64]),
        b: Arrow::StringArray.from_values(["x", "z"]),
        w: Arrow::Int64Array.from_values([100_i64, 200_i64]),
      })

      joined = left.join(right, on: ["a", "b"])

      joined.row_count.should eq(1)
      joined["v"].to_a.should eq([10_i64])
      joined["w"].to_a.should eq([100_i64])
    end

    it "returns an empty result with the right schema for no matches" do
      empty_right = join_right.filter(col("id") > lit(100))
      none = join_left.join(empty_right, on: "id")

      none.row_count.should eq(0)
      none.column_names.should eq(["id", "name", "score", "label"])
    end

    it "keeps every left row when the right side is empty" do
      empty_right = join_right.filter(col("id") > lit(100))
      joined = join_left.join(empty_right, on: "id", how: :left)

      joined.row_count.should eq(4)
      joined["label"].to_a.should eq([nil, nil, nil, nil])
    end

    it "raises ColumnNotFound for an unknown key" do
      expect_raises(Prism::ColumnNotFound, /nope/) do
        join_left.join(join_right, on: "nope")
      end
    end

    it "raises for incompatible key dtypes" do
      left = Prism.from_columns({id: Arrow::Int64Array.from_values([1_i64])})
      right = Prism.from_columns({id: Arrow::StringArray.from_values(["1"])})

      expect_raises(Prism::DtypeError, /key/) { left.join(right, on: "id") }
    end

    it "rejects an unknown join type" do
      expect_raises(ArgumentError) do
        join_left.join(join_right, on: "id", how: :sideways)
      end
    end

    it "requires both left_on and right_on together" do
      expect_raises(ArgumentError) do
        join_left.join(join_right, left_on: "id")
      end
    end
  end

  describe "join key dtypes" do
    # The identical-dtype half of the matrix: every dtype `RowKeys` can key on
    # joins with a hand-built expectation.
    it "joins on every key dtype RowKeys handles" do
      i256 = ->(value : Int128) { Arrow::I256.from_i128(value) }
      cases = {
        "Int8"          => {Arrow::PrimitiveArray(Int8).from_values([1_i8, 2_i8]).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int8).from_values([1_i8, 3_i8]).as(Arrow::ArrayBase)},
        "Int16"         => {Arrow::PrimitiveArray(Int16).from_values([1_i16, 2_i16]).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int16).from_values([1_i16, 3_i16]).as(Arrow::ArrayBase)},
        "Int32"         => {Arrow::PrimitiveArray(Int32).from_values([1_i32, 2_i32]).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int32).from_values([1_i32, 3_i32]).as(Arrow::ArrayBase)},
        "Int64"         => {Arrow::Int64Array.from_values([1_i64, 2_i64]).as(Arrow::ArrayBase), Arrow::Int64Array.from_values([1_i64, 3_i64]).as(Arrow::ArrayBase)},
        "UInt8"         => {Arrow::PrimitiveArray(UInt8).from_values([1_u8, 2_u8]).as(Arrow::ArrayBase), Arrow::PrimitiveArray(UInt8).from_values([1_u8, 3_u8]).as(Arrow::ArrayBase)},
        "UInt16"        => {Arrow::PrimitiveArray(UInt16).from_values([1_u16, 2_u16]).as(Arrow::ArrayBase), Arrow::PrimitiveArray(UInt16).from_values([1_u16, 3_u16]).as(Arrow::ArrayBase)},
        "UInt32"        => {Arrow::PrimitiveArray(UInt32).from_values([1_u32, 2_u32]).as(Arrow::ArrayBase), Arrow::PrimitiveArray(UInt32).from_values([1_u32, 3_u32]).as(Arrow::ArrayBase)},
        "UInt64"        => {Arrow::PrimitiveArray(UInt64).from_values([1_u64, 2_u64]).as(Arrow::ArrayBase), Arrow::PrimitiveArray(UInt64).from_values([1_u64, 3_u64]).as(Arrow::ArrayBase)},
        "Float32"       => {Arrow::PrimitiveArray(Float32).from_values([1.5_f32, 2.5_f32]).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Float32).from_values([1.5_f32, 3.5_f32]).as(Arrow::ArrayBase)},
        "Float64"       => {Arrow::Float64Array.from_values([1.5, 2.5]).as(Arrow::ArrayBase), Arrow::Float64Array.from_values([1.5, 3.5]).as(Arrow::ArrayBase)},
        "Utf8"          => {Arrow::StringArray.from_values(["a", "b"]).as(Arrow::ArrayBase), Arrow::StringArray.from_values(["a", "c"]).as(Arrow::ArrayBase)},
        "LargeUtf8"     => {Arrow::LargeStringArray.from_values(["a", "b"]).as(Arrow::ArrayBase), Arrow::LargeStringArray.from_values(["a", "c"]).as(Arrow::ArrayBase)},
        "Utf8View"      => {Arrow::StringViewArray.from_values(["a", "b"]).as(Arrow::ArrayBase), Arrow::StringViewArray.from_values(["a", "c"]).as(Arrow::ArrayBase)},
        "Binary"        => {Arrow::BinaryArray.from_values([Bytes[1_u8], Bytes[2_u8]]).as(Arrow::ArrayBase), Arrow::BinaryArray.from_values([Bytes[1_u8], Bytes[3_u8]]).as(Arrow::ArrayBase)},
        "Date32"        => {Arrow::PrimitiveArray(Int32).from_values([10_i32, 20_i32]).with_data_type(Arrow::DataType.date32).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int32).from_values([10_i32, 30_i32]).with_data_type(Arrow::DataType.date32).as(Arrow::ArrayBase)},
        "Date64"        => {Arrow::PrimitiveArray(Int64).from_values([86_400_000_i64, 172_800_000_i64]).with_data_type(Arrow::DataType.date64).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int64).from_values([86_400_000_i64, 259_200_000_i64]).with_data_type(Arrow::DataType.date64).as(Arrow::ArrayBase)},
        "Timestamp"     => {Arrow::PrimitiveArray(Int64).from_values([1_000_000_i64, 2_000_000_i64]).with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int64).from_values([1_000_000_i64, 3_000_000_i64]).with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)).as(Arrow::ArrayBase)},
        "Duration"      => {Arrow::PrimitiveArray(Int64).from_values([1_000_i64, 2_000_i64]).with_data_type(Arrow::DataType.duration(Arrow::TimeUnit::Millisecond)).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int64).from_values([1_000_i64, 3_000_i64]).with_data_type(Arrow::DataType.duration(Arrow::TimeUnit::Millisecond)).as(Arrow::ArrayBase)},
        "Interval(ym)"  => {Arrow::PrimitiveArray(Int32).from_values([1_i32, 2_i32]).with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::YearMonth)).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int32).from_values([1_i32, 3_i32]).with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::YearMonth)).as(Arrow::ArrayBase)},
        "Interval(dt)"  => {Arrow::PrimitiveArray(Int64).from_values([1_000_i64, 2_000_i64]).with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::DayTime)).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int64).from_values([1_000_i64, 3_000_i64]).with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::DayTime)).as(Arrow::ArrayBase)},
        "Decimal128"    => {Arrow::PrimitiveArray(Int128).from_values([123_i128, 456_i128]).with_data_type(Arrow::DataType.decimal128(10, 2)).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Int128).from_values([123_i128, 789_i128]).with_data_type(Arrow::DataType.decimal128(10, 2)).as(Arrow::ArrayBase)},
        "Decimal256"    => {Arrow::PrimitiveArray(Arrow::I256).from_values([i256.call(123_i128), i256.call(456_i128)]).with_data_type(Arrow::DataType.decimal256(40, 2)).as(Arrow::ArrayBase), Arrow::PrimitiveArray(Arrow::I256).from_values([i256.call(123_i128), i256.call(789_i128)]).with_data_type(Arrow::DataType.decimal256(40, 2)).as(Arrow::ArrayBase)},
        "Dictionary"    => {Arrow::DictionaryArray(Int32).from_options(["a", "b"]).as(Arrow::ArrayBase), Arrow::DictionaryArray(Int32).from_options(["a", "c"]).as(Arrow::ArrayBase)},
        "List"          => {Arrow::ListArray.from_iter_primitive(Int64, [[1_i64, 2_i64], [3_i64]]).as(Arrow::ArrayBase), Arrow::ListArray.from_iter_primitive(Int64, [[1_i64, 2_i64], [4_i64]]).as(Arrow::ArrayBase)},
        "FixedSizeList" => {Arrow::FixedSizeListArray.from_iter_primitive(Int64, [[1_i64, 2_i64], [3_i64, 4_i64]], 2).as(Arrow::ArrayBase), Arrow::FixedSizeListArray.from_iter_primitive(Int64, [[1_i64, 2_i64], [5_i64, 6_i64]], 2).as(Arrow::ArrayBase)},
      }

      cases.each do |label, (left_key, right_key)|
        left = Prism.from_columns({
          "k"  => left_key,
          "lv" => Arrow::Int64Array.from_values([10_i64, 20_i64]),
        })
        right = Prism.from_columns({
          "k"  => right_key,
          "rv" => Arrow::Int64Array.from_values([100_i64, 200_i64]),
        })

        joined = left.join(right, on: "k")
        joined.row_count.should eq(1), label
        joined["lv"].to_a.should eq([10_i64]), label
        joined["rv"].to_a.should eq([100_i64]), label

        left_joined = left.join(right, on: "k", how: :left)
        left_joined.row_count.should eq(2), label
        left_joined["rv"].to_a.should eq([100_i64, nil]), label
      end
    end

    it "joins on a boolean key" do
      # Two booleans cannot give one match and one miss with a two-row left, so
      # this case stands alone rather than joining the uniform matrix.
      left = Prism.from_columns({
        "k"  => Arrow::BooleanArray.from_values([true, false]).as(Arrow::ArrayBase),
        "lv" => Arrow::Int64Array.from_values([10_i64, 20_i64]),
      })
      right = Prism.from_columns({
        "k"  => Arrow::BooleanArray.from_values([true]).as(Arrow::ArrayBase),
        "rv" => Arrow::Int64Array.from_values([100_i64]),
      })

      joined = left.join(right, on: "k")
      joined.row_count.should eq(1)
      joined["lv"].to_a.should eq([10_i64])
      left.join(right, on: "k", how: :left)["rv"].to_a.should eq([100_i64, nil])
      left.join(right, on: "k", nulls_equal: true).row_count.should eq(1)
    end

    it "matches integer and float widths through their lossless supertype" do
      # `left_on`/`right_on` with different key dtypes is not a dtype error when
      # a lossless common dtype exists: matching happens in the wider one.
      narrow = Prism.from_columns({
        "id" => Arrow::PrimitiveArray(Int32).from_values([1_i32, 2_i32]).as(Arrow::ArrayBase),
        "lv" => Arrow::Int64Array.from_values([10_i64, 20_i64]),
      })
      wide = Prism.from_columns({
        "id" => Arrow::Int64Array.from_values([1_i64, 3_i64]).as(Arrow::ArrayBase),
        "rv" => Arrow::Int64Array.from_values([100_i64, 300_i64]),
      })

      joined = narrow.join(wide, on: "id")
      joined.row_count.should eq(1)
      joined["rv"].to_a.should eq([100_i64])
      # The output keeps the left key's dtype.
      joined.dtypes["id"].should eq(Arrow::DataType.int32)

      reversed = wide.join(narrow, on: "id")
      reversed.row_count.should eq(1)
      reversed.dtypes["id"].should eq(Arrow::DataType.int64)

      unsigned = Prism.from_columns({
        "id" => Arrow::PrimitiveArray(UInt8).from_values([1_u8]).as(Arrow::ArrayBase),
      })
      wider = Prism.from_columns({
        "id" => Arrow::PrimitiveArray(UInt16).from_values([1_u16]).as(Arrow::ArrayBase),
        "rv" => Arrow::Int64Array.from_values([7_i64]),
      })
      unsigned.join(wider, on: "id")["rv"].to_a.should eq([7_i64])

      small = Prism.from_columns({
        "id" => Arrow::PrimitiveArray(Float32).from_values([1.5_f32]).as(Arrow::ArrayBase),
      })
      larger = Prism.from_columns({
        "id" => Arrow::Float64Array.from_values([1.5]).as(Arrow::ArrayBase),
      })
      small.join(larger, on: "id").row_count.should eq(1)
    end

    it "keeps the left rows of a left join across key widths" do
      narrow = Prism.from_columns({
        "id" => Arrow::PrimitiveArray(Int32).from_values([1_i32, 2_i32]).as(Arrow::ArrayBase),
        "lv" => Arrow::StringArray.from_values(["a", "b"]),
      })
      wide = Prism.from_columns({
        "id" => Arrow::Int64Array.from_values([1_i64]).as(Arrow::ArrayBase),
        "rv" => Arrow::StringArray.from_values(["A"]),
      })

      joined = narrow.join(wide, on: "id", how: :left)
      joined.column_names.should eq(["id", "lv", "rv"])
      joined["id"].to_a.should eq([1_i32, 2_i32])
      joined["rv"].to_a.should eq(["A", nil])

      narrow.join(wide, on: "id", how: :semi)["id"].to_a.should eq([1_i32])
      narrow.join(wide, on: "id", how: :anti)["id"].to_a.should eq([2_i32])
    end

    it "refuses a coalesced right or full join whose left key cannot hold the right" do
      narrow = Prism.from_columns({
        "id" => Arrow::PrimitiveArray(Int32).from_values([1_i32]).as(Arrow::ArrayBase),
      })
      wide = Prism.from_columns({
        "id" => Arrow::Int64Array.from_values([1_i64, 5_i64]).as(Arrow::ArrayBase),
      })

      # The filled key would be stored in the left dtype, which cannot represent
      # every right-only key; both are refused with the same advice.
      expect_raises(Prism::DtypeError, /cast/) do
        narrow.join(wide, on: "id", how: :right)
      end
      expect_raises(Prism::DtypeError, /cast/) do
        narrow.join(wide, on: "id", how: :full, coalesce: true)
      end

      # The other direction fits: a wider left key can hold every right key, so
      # the coalesced right join fills it from the right side.
      wide_left = Prism.from_columns({
        "id" => Arrow::Int64Array.from_values([1_i64]).as(Arrow::ArrayBase),
      })
      narrow_right = Prism.from_columns({
        "id" => Arrow::PrimitiveArray(Int32).from_values([1_i32, 5_i32]).as(Arrow::ArrayBase),
      })
      filled = wide_left.join(narrow_right, on: "id", how: :right)
      filled.dtypes["id"].should eq(Arrow::DataType.int64)
      filled["id"].to_a.should eq([1_i64, 5_i64])

      # Without coalescing the two key columns stay separate, so it works.
      uncoalesced = narrow.join(wide, on: "id", how: :full, coalesce: false)
      uncoalesced.column_names.should eq(["id", "id_right"])
      uncoalesced["id"].to_a.should eq([1_i32, nil])
      uncoalesced["id_right"].to_a.should eq([1_i64, 5_i64])
    end

    it "still refuses pairs with no lossless common dtype" do
      ints = Prism.from_columns({
        "id" => Arrow::Int64Array.from_values([1_i64]),
      })
      floats = Prism.from_columns({
        "id" => Arrow::Float64Array.from_values([1.0]),
      })
      text = Prism.from_columns({
        "id" => Arrow::StringArray.from_values(["1"]),
      })
      unsigned = Prism.from_columns({
        "id" => Arrow::PrimitiveArray(UInt64).from_values([1_u64]).as(Arrow::ArrayBase),
      })

      expect_raises(Prism::DtypeError, /key/) { ints.join(floats, on: "id") }
      expect_raises(Prism::DtypeError, /key/) { ints.join(text, on: "id") }
      expect_raises(Prism::DtypeError, /key/) { ints.join(unsigned, on: "id") }
    end

    it "plans the widening the same way lazily" do
      narrow = Prism.from_columns({
        "id" => Arrow::PrimitiveArray(Int32).from_values([1_i32, 2_i32]).as(Arrow::ArrayBase),
        "lv" => Arrow::Int64Array.from_values([10_i64, 20_i64]),
      })
      wide = Prism.from_columns({
        "id" => Arrow::Int64Array.from_values([1_i64, 3_i64]).as(Arrow::ArrayBase),
        "rv" => Arrow::Int64Array.from_values([100_i64, 300_i64]),
      })

      lazy = narrow.lazy.join(wide.lazy, on: "id")
      eager = narrow.join(wide, on: "id")

      lazy.schema.should eq(eager.schema)
      lazy.collect.to_arrow.should eq(eager.to_arrow)
    end
  end

  describe "join option matrix" do
    # The same left/right rows, once whole and once in two batches each: a join
    # consolidates both sides, so where a chunk boundary falls cannot change the
    # answer for any option.
    it "answers the same rows with chunked sides as with whole sides" do
      whole_left = Prism.from_columns({
        "id"  => Arrow::Int64Array.from_nullable([1_i64, 2_i64, 3_i64, nil]),
        "lv"  => Arrow::StringArray.from_values(["a", "b", "c", "d"]),
        "dup" => Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64]),
      })
      whole_right = Prism.from_columns({
        "id"  => Arrow::Int64Array.from_nullable([1_i64, 2_i64, 2_i64, nil]),
        "rv"  => Arrow::StringArray.from_values(["A", "B1", "B2", "N"]),
        "dup" => Arrow::Int64Array.from_values([100_i64, 200_i64, 500_i64, 400_i64]),
      })
      named_right = Prism.from_columns({
        "rid" => Arrow::Int64Array.from_nullable([1_i64, 2_i64, 2_i64, 5_i64]),
        "rv"  => Arrow::StringArray.from_values(["A", "B1", "B2", "E"]),
      })

      chunk = ->(frame : Prism::DataFrame) do
        batch = frame.to_arrow
        half = batch.num_rows // 2
        Prism::DataFrame.new(
          frame.schema, [batch.slice(0, half), batch.slice(half, batch.num_rows - half)]
        )
      end

      left = chunk.call(whole_left)
      right = chunk.call(whole_right)
      named = chunk.call(named_right)

      cases = {
        "inner"               => {whole_left.join(whole_right, on: "id"), left.join(right, on: "id")},
        "left"                => {whole_left.join(whole_right, on: "id", how: :left), left.join(right, on: "id", how: :left)},
        "right"               => {whole_left.join(whole_right, on: "id", how: :right), left.join(right, on: "id", how: :right)},
        "full"                => {whole_left.join(whole_right, on: "id", how: :full), left.join(right, on: "id", how: :full)},
        "full coalesce"       => {whole_left.join(whole_right, on: "id", how: :full, coalesce: true), left.join(right, on: "id", how: :full, coalesce: true)},
        "semi"                => {whole_left.join(whole_right, on: "id", how: :semi), left.join(right, on: "id", how: :semi)},
        "anti"                => {whole_left.join(whole_right, on: "id", how: :anti), left.join(right, on: "id", how: :anti)},
        "nulls equal"         => {whole_left.join(whole_right, on: "id", nulls_equal: true), left.join(right, on: "id", nulls_equal: true)},
        "custom suffix"       => {whole_left.join(whole_right, on: "id", suffix: "_r"), left.join(right, on: "id", suffix: "_r")},
        "differently named"   => {whole_left.join(named_right, left_on: "id", right_on: "rid"), left.join(named, left_on: "id", right_on: "rid")},
        "differently named r" => {whole_left.join(named_right, left_on: "id", right_on: "rid", how: :right), left.join(named, left_on: "id", right_on: "rid", how: :right)},
      }

      cases.each do |label, (whole, chunked)|
        chunked.schema.should eq(whole.schema), "#{label}: schema"
        chunked.to_arrow.should eq(whole.to_arrow), "#{label}: rows"
      end
    end
  end

  describe "Prism.concat" do
    it "stacks frames vertically" do
      combined = Prism.concat([join_left, join_left])

      combined.row_count.should eq(8)
      combined.column_names.should eq(["id", "name", "score"])
      combined["id"].to_a.should eq([1_i64, 2_i64, 3_i64, 4_i64] * 2)
    end

    it "rejects frames with different schemas" do
      other = Prism.from_columns({id: Arrow::Int64Array.from_values([9_i64])})

      expect_raises(Prism::SchemaError) { Prism.concat([join_left, other]) }
    end

    # A zero-row frame contributes no rows, so its nullability cannot violate the
    # others' non-null columns. Building a seed frame from an empty array used to
    # fail with "schema differs (["id", "name", "score"] vs ["id", "name",
    # "score"])", which is self-contradictory.
    # An empty seed frame's columns come out non-nullable (nullability is derived
    # from the data), while a frame that holds nulls is nullable; the mismatch
    # used to fail with "schema differs (["id", "name", "score"] vs ["id", "name",
    # "score"])". A zero-row frame carries no rows, so it cannot violate the
    # nullable contract either way.
    it "accepts a zero-row frame whose columns differ only in nullability" do
      nullable = Prism.from_columns({
        id:    Arrow::Int64Array.from_nullable([1_i64, nil]),
        name:  Arrow::StringArray.from_nullable(["a", nil]),
        score: Arrow::Float64Array.from_nullable([1.0, nil]),
      })
      seed = Prism.from_columns({
        id:    Arrow::Int64Array.from_values([] of Int64),
        name:  Arrow::StringArray.from_values([] of String),
        score: Arrow::Float64Array.from_values([] of Float64),
      })
      seed.schema.fields[0].nullable?.should be_false
      nullable.schema.fields[0].nullable?.should be_true

      combined = Prism.concat([seed, nullable])

      combined.row_count.should eq(2)
      combined.schema.should eq(nullable.schema)
      combined["name"].to_a.should eq(["a", nil])

      # Order must not matter, and an all-empty input still carries a schema.
      Prism.concat([nullable, seed]).schema.should eq(nullable.schema)
      Prism.concat([seed]).row_count.should eq(0)
    end

    it "still rejects a zero-row frame with a different dtype" do
      seed = Prism.from_columns({
        id:    Arrow::PrimitiveArray(Int32).from_nullable([] of Int32?),
        name:  Arrow::StringArray.from_nullable([] of String?),
        score: Arrow::Float64Array.from_nullable([] of Float64?),
      })

      expect_raises(Prism::SchemaError, /id: Int64 vs Int32/) do
        Prism.concat([join_left, seed])
      end
    end

    it "names the difference instead of repeating the column list" do
      # Same names, different dtypes: the old message said the schemas differed
      # and then printed two identical name lists.
      other = Prism.from_columns({
        id:    Arrow::Int64Array.from_values([9_i64]),
        name:  Arrow::StringArray.from_values(["w"]),
        score: Arrow::Int64Array.from_values([7_i64]),
      })

      expect_raises(Prism::SchemaError, /score: Float64 vs Int64/) do
        Prism.concat([join_left, other])
      end

      wider = Prism.from_columns({
        id:    Arrow::Int64Array.from_values([9_i64]),
        name:  Arrow::StringArray.from_values(["w"]),
        score: Arrow::Float64Array.from_values([7.0]),
        extra: Arrow::Int64Array.from_values([1_i64]),
      })

      expect_raises(Prism::SchemaError, /extra/) do
        Prism.concat([join_left, wider])
      end

      narrower = Prism.from_columns({
        id:   Arrow::Int64Array.from_values([9_i64]),
        name: Arrow::StringArray.from_values(["w"]),
      })

      expect_raises(Prism::SchemaError, /missing column "score"/) do
        Prism.concat([join_left, narrower])
      end
    end

    it "rejects an empty list" do
      expect_raises(ArgumentError) { Prism.concat([] of Prism::DataFrame) }
    end
  end

  describe "#hstack" do
    it "concatenates columns side by side" do
      right = Prism.from_columns({extra: Arrow::Int64Array.from_values([9_i64, 8_i64, 7_i64, 6_i64])})
      wide = join_left.hstack(right)

      wide.column_names.should eq(["id", "name", "score", "extra"])
      wide["extra"].to_a.should eq([9_i64, 8_i64, 7_i64, 6_i64])
    end

    it "rejects mismatched row counts" do
      right = Prism.from_columns({extra: Arrow::Int64Array.from_values([9_i64])})

      expect_raises(ArgumentError) { join_left.hstack(right) }
    end

    it "rejects duplicate column names" do
      right = Prism.from_columns({name: Arrow::StringArray.from_values(["w", "x", "y", "z"])})

      expect_raises(Prism::DuplicateColumn) { join_left.hstack(right) }
    end
  end
end
