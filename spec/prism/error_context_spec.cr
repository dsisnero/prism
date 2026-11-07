require "../spec_helper"

include Prism::DSL

Prism.define_schema ContextSchema, id: Int64

private def error_frame : Prism::DataFrame
  Prism.from_columns({
    "k" => Arrow::StringArray.from_values(["a", "b"]),
    "v" => Arrow::Int64Array.from_values([1_i64, 2_i64]),
    "s" => Arrow::StringArray.from_values(["x", "y"]),
  })
end

private def short_mask : Prism::Series
  Prism::Series.new(
    "mask",
    [Arrow::BooleanArray.from_values([true])] of Arrow::ArrayBase,
    Arrow::DataType.boolean,
  )
end

# Every public failure path has to say *what* failed: the column name, the
# expression, the mask. This is principle 6 ("fail with context") as a matrix,
# so a new verb that raises a bare `DtypeError` fails here instead of downstream.
describe "error context" do
  it "names a missing column wherever a name is taken" do
    frame = error_frame
    actions = {
      "df[...]"       => -> { frame["nope"] },
      "select"        => -> { frame.select("nope") },
      "drop"          => -> { frame.drop("nope") },
      "rename"        => -> { frame.rename("nope", "x") },
      "sort_by"       => -> { frame.sort_by("nope") },
      "distinct"      => -> { frame.distinct("nope") },
      "drop_nulls"    => -> { frame.drop_nulls("nope") },
      "cast"          => -> { frame.cast({"nope" => Arrow::DataType.int64}) },
      "fill_null"     => -> { frame.fill_null({"nope" => 0_i64}) },
      "join"          => -> { frame.join(frame, on: "nope") },
      "aggregate"     => -> { frame.group_by("k").aggregate(total: col("nope").sum) },
      "filter"        => -> { frame.filter(col("nope") > lit(1_i64)) },
      "with_column"   => -> { frame.with_column("w", col("nope") + lit(1_i64)) },
      "lazy select"   => -> { frame.lazy.select("nope") },
      "lazy filter"   => -> { frame.lazy.filter(col("nope") > lit(1_i64)) },
      "lazy group_by" => -> { frame.lazy.group_by("k").aggregate(total: col("nope").sum) },
    }

    actions.each do |label, action|
      begin
        action.call
      rescue error : Prism::ColumnNotFound
        error.message.not_nil!.should contain("nope"), label
      else
        fail "#{label}: expected ColumnNotFound, nothing was raised"
      end
    end
  end

  it "names a duplicate or reserved name" do
    frame = error_frame

    expect_raises(Prism::DuplicateColumn, /column "v"/) do
      frame.with_row_index("v")
    end
    expect_raises(Prism::DuplicateColumn, /column "k"/) { frame.hstack(frame) }
    expect_raises(Prism::DuplicateColumn, /column "k"/) do
      frame.group_by("k").aggregate(k: col("v").sum)
    end
    expect_raises(Prism::DuplicateColumn, /"k"/) { frame.select(col("k"), col("k")) }
  end

  it "names the operand in a dtype error" do
    frame = error_frame

    # A filter predicate has to be boolean, and the message says which column.
    expect_raises(Prism::DtypeError, /column "v"/) { frame.filter(col("v")) }
    expect_raises(Prism::DtypeError, /column "v"/) { frame.lazy.filter(col("v")) }
    expect_raises(Prism::DtypeError, /column "v"/) do
      frame.with_column("w", if_else(col("v"), lit(1_i64), lit(2_i64)))
    end

    # A series operation names the series, including a membership set that does
    # not unify with the column.
    expect_raises(Prism::DtypeError, /"v"/) { frame["v"].is_in(["x"]) }
    expect_raises(Prism::DtypeError, /"s"/) { frame["s"] + frame["s"] }
    expect_raises(Prism::DtypeError, /"s"/) { frame["s"].sum }
    expect_raises(Prism::DtypeError, /"s"/) { frame["s"].fill_null(0_i64) }
    expect_raises(Prism::DtypeError, /column "s"/) do
      frame.cast({"s" => Arrow::DataType.int64})
    end
  end

  it "names the mask in a length error, not an internal copy" do
    frame = error_frame

    expect_raises(ArgumentError, /mask "mask"/) { frame.filter(short_mask) }
    expect_raises(ArgumentError, /mask "mask"/) { frame.remove(short_mask) }
  end

  it "names the column in an aggregation error" do
    frame = error_frame

    # The aggregate runs through an internal `Series`; it has to carry the
    # operand's name, not "aggregate".
    expect_raises(Prism::DtypeError, /"s"/) do
      frame.group_by("k").aggregate(total: col("s").sum)
    end
    expect_raises(Prism::DtypeError, /"s"/) do
      frame.lazy.group_by("k").aggregate(total: col("s").sum).collect
    end
    expect_raises(Prism::DtypeError, /"s"/) { frame.group_by("k").sum("s") }

    expect_raises(Prism::InvalidAggregation, /"total"/) do
      frame.group_by("k").aggregate(total: col("v"))
    end
    expect_raises(Prism::MissingAlias, /sum\(col:v\)/) do
      frame.group_by("k").agg(col("v").sum)
    end
  end

  it "names the column in a schema or writer error" do
    frame = error_frame
    other = Prism.from_columns({
      "k" => Arrow::Int64Array.from_values([1_i64]),
      "v" => Arrow::Int64Array.from_values([1_i64]),
      "s" => Arrow::StringArray.from_values(["x"]),
    })

    expect_raises(Prism::SchemaError, /column k/) { Prism.concat([frame, other]) }

    binary = Prism.from_columns({
      "b" => Arrow::BinaryArray.from_values([Bytes[1_u8]]).as(Arrow::ArrayBase),
    })
    expect_raises(Prism::UnsupportedOperation, /column "b"/) do
      Prism.write_csv(IO::Memory.new, binary)
    end
  end

  it "names the field in a typed-frame mismatch" do
    expect_raises(Prism::DtypeError, /field "id"/) do
      ContextSchema.from_dataframe(error_frame)
    end
  end
end
