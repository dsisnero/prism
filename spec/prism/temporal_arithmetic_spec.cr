require "../spec_helper"

include Prism::DSL

private def timestamp(values : Array(Int64), unit = Arrow::TimeUnit::Microsecond)
  Arrow::PrimitiveArray(Int64).from_values(values)
    .with_data_type(Arrow::DataType.timestamp(unit)).as(Arrow::ArrayBase)
end

private def duration(values : Array(Int64), unit = Arrow::TimeUnit::Microsecond)
  Arrow::PrimitiveArray(Int64).from_values(values)
    .with_data_type(Arrow::DataType.duration(unit)).as(Arrow::ArrayBase)
end

private def date32(values : Array(Int32))
  Arrow::PrimitiveArray(Int32).from_values(values)
    .with_data_type(Arrow::DataType.date32).as(Arrow::ArrayBase)
end

private def date64(values : Array(Int64))
  Arrow::PrimitiveArray(Int64).from_values(values)
    .with_data_type(Arrow::DataType.date64).as(Arrow::ArrayBase)
end

private def interval_ym(values : Array(Int32))
  Arrow::PrimitiveArray(Int32).from_values(values)
    .with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::YearMonth)).as(Arrow::ArrayBase)
end

# DayTime and MonthDayNano are packed (`Arrow.interval_*` has the layout), so
# they are built through the packing helpers rather than from raw integers.
private def interval_dt(values : Array(Tuple(Int32, Int32)))
  Arrow::PrimitiveArray(Int64)
    .from_values(values.map { |(days, milliseconds)| Arrow.interval_day_time(days, milliseconds) })
    .with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::DayTime)).as(Arrow::ArrayBase)
end

private def interval_mdn(values : Array(Tuple(Int32, Int32, Int64)))
  Arrow::PrimitiveArray(Int128)
    .from_values(values.map { |(months, days, nanos)| Arrow.interval_month_day_nano(months, days, nanos) })
    .with_data_type(Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano)).as(Arrow::ArrayBase)
end

private def temporal_frame : Prism::DataFrame
  Prism.from_columns({
    "ts"     => timestamp([1_000_000_i64, 2_000_000_i64]),
    "ts2"    => timestamp([1_000_000_i64, 1_500_000_i64]),
    "ts_s"   => timestamp([1_i64, 2_i64], Arrow::TimeUnit::Second),
    "date"   => date32([10_i32, 20_i32]),
    "date2"  => date32([5_i32, 20_i32]),
    "day64"  => date64([86_400_000_i64, 172_800_000_i64]),
    "day64b" => date64([0_i64, 86_400_000_i64]),
    "dur"    => duration([1_000_000_i64, 2_000_000_i64]),
    "dur2"   => duration([500_000_i64, 0_i64]),
    "dur_s"  => duration([1_i64, 1_i64], Arrow::TimeUnit::Second),
    "ym"     => interval_ym([1_i32, -2_i32]),
    "ym2"    => interval_ym([2_i32, 5_i32]),
    "dt"     => interval_dt([{1_i32, 0_i32}, {0_i32, 0_i32}]),
    "mdn"    => interval_mdn([{1_i32, 1_i32, 0_i64}, {2_i32, 0_i32, 0_i64}]),
    "i64"    => Arrow::Int64Array.from_values([2_i64, 3_i64]),
    "txt"    => Arrow::StringArray.from_values(["a", "b"]),
  })
end

# Builds the column, so `RecordBatch` itself checks that the declared dtype is
# the dtype the kernel produced.
private def compute(frame : Prism::DataFrame, expr : Prism::Expr) : Prism::Series
  frame.with_column("r", expr)["r"]
end

describe "temporal arithmetic" do
  it "subtracts a timestamp from a timestamp into a duration of the same unit" do
    frame = temporal_frame
    result = compute(frame, col("ts") - col("ts2"))

    result.dtype.should eq(Arrow::DataType.duration(Arrow::TimeUnit::Microsecond))
    result.to_a.should eq([0.seconds, 500.milliseconds])
  end

  it "refuses timestamps of different units, because the kernel does" do
    frame = temporal_frame

    expect_raises(Prism::DtypeError, /cannot sub/) do
      compute(frame, col("ts") - col("ts_s"))
    end
  end

  it "adds and subtracts a duration to a timestamp" do
    frame = temporal_frame

    added = compute(frame, col("ts") + col("dur"))
    added.dtype.should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond))
    added.to_a.should eq([Time.utc(1970, 1, 1, 0, 0, 2), Time.utc(1970, 1, 1, 0, 0, 4)])

    subtracted = compute(frame, col("ts") - col("dur2"))
    subtracted.to_a.should eq([Time.utc(1970, 1, 1, 0, 0, 0, nanosecond: 500_000_000), Time.unix(2)])
  end

  it "takes a duration plus a timestamp as the commutative add" do
    frame = temporal_frame
    result = compute(frame, col("dur") + col("ts"))

    result.dtype.should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond))
    result.to_a.should eq([Time.utc(1970, 1, 1, 0, 0, 2), Time.utc(1970, 1, 1, 0, 0, 4)])
  end

  it "refuses a duration minus a timestamp and mismatched units" do
    frame = temporal_frame

    expect_raises(Prism::DtypeError, /cannot combine/) do
      compute(frame, col("dur") - col("ts"))
    end
    expect_raises(Prism::DtypeError, /cannot combine/) do
      compute(frame, col("ts") + col("dur_s"))
    end
  end

  it "adds an interval to a timestamp, in each interval unit" do
    frame = temporal_frame

    months = compute(frame, col("ts") + col("ym"))
    months.dtype.should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond))
    months.to_a.should eq([Time.utc(1970, 2, 1, 0, 0, 1), Time.utc(1969, 11, 1, 0, 0, 2)])

    days = compute(frame, col("ts") + col("dt"))
    days.to_a.should eq([Time.utc(1970, 1, 2, 0, 0, 1), Time.utc(1970, 1, 1, 0, 0, 2)])

    months = compute(frame, col("ts") - col("mdn"))
    months.to_a.should eq([Time.utc(1969, 11, 30, 0, 0, 1), Time.utc(1969, 11, 1, 0, 0, 2)])
  end

  it "subtracts a date from a date into a duration, seconds for date32 and millis for date64" do
    frame = temporal_frame

    days = compute(frame, col("date") - col("date2"))
    days.dtype.should eq(Arrow::DataType.duration(Arrow::TimeUnit::Second))
    days.to_a.should eq([5.days, 0.seconds])

    millis = compute(frame, col("day64") - col("day64b"))
    millis.dtype.should eq(Arrow::DataType.duration(Arrow::TimeUnit::Millisecond))
    millis.to_a.should eq([86_400.seconds, 86_400.seconds])
  end

  it "adds and subtracts an interval to a date, keeping the date dtype" do
    frame = temporal_frame

    months = compute(frame, col("date") + col("ym"))
    months.dtype.should eq(Arrow::DataType.date32)
    months.to_a.should eq([Time.utc(1970, 2, 11), Time.utc(1969, 11, 21)])

    days = compute(frame, col("date") - col("dt"))
    days.dtype.should eq(Arrow::DataType.date32)
    days.to_a.should eq([Time.utc(1970, 1, 10), Time.utc(1970, 1, 21)])
  end

  it "adds and subtracts same-unit intervals, and scales them by an integer" do
    frame = temporal_frame

    summed = compute(frame, col("ym") + col("ym2"))
    summed.dtype.should eq(Arrow::DataType.interval(Arrow::IntervalUnit::YearMonth))
    summed.to_arrow.as(Arrow::PrimitiveArray(Int32)).to_a.should eq([3_i32, 3_i32])

    scaled = compute(frame, col("ym") * lit(10))
    scaled.dtype.should eq(Arrow::DataType.interval(Arrow::IntervalUnit::YearMonth))
    scaled.to_arrow.as(Arrow::PrimitiveArray(Int32)).to_a.should eq([10_i32, -20_i32])

    mirrored = compute(frame, lit(10) * col("ym"))
    mirrored.to_arrow.as(Arrow::PrimitiveArray(Int32)).to_a.should eq([10_i32, -20_i32])
  end

  it "scales a MonthDayNano interval by a float, but not the other units" do
    frame = temporal_frame

    scaled = compute(frame, col("mdn") * lit(2.0))
    scaled.dtype.should eq(Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano))
    scaled.to_arrow.as(Arrow::PrimitiveArray(Int128)).to_a
      .should eq([Arrow.interval_month_day_nano(2, 2, 0), Arrow.interval_month_day_nano(4, 0, 0)])

    expect_raises(Prism::DtypeError, /cannot combine/) do
      compute(frame, col("dt") * lit(2.0))
    end
  end

  it "refuses the pairs the kernels do not implement" do
    frame = temporal_frame

    expect_raises(Prism::DtypeError, /arithmetic needs/) do
      compute(frame, col("ts") + col("ts"))
    end
    expect_raises(Prism::DtypeError, /arithmetic needs/) do
      compute(frame, col("date") + col("date"))
    end
    expect_raises(Prism::DtypeError, /cannot combine/) do
      compute(frame, col("ts") - col("i64"))
    end
    expect_raises(Prism::DtypeError, /cannot combine/) do
      compute(frame, col("ym") + col("dt"))
    end
    expect_raises(Prism::DtypeError, /arithmetic needs/) do
      compute(frame, col("txt") + col("txt"))
    end
  end
end
