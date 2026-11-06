# The `read_csv` comparison behind `shard_issues/arrow-cr.done.4.md`: an all-Utf8
# read through `arrow-cr`'s CSV reader against Crystal's stdlib lexer plus the
# same four `StringArray` builders, on one 1e6-row x 4-column file.
#
# Run with `crystal run --release bench/csv_compare.cr [rows]`. The file is
# generated at `temp/bench/read_csv_probe.csv` (one row per line: a short region
# name, an id, a quantity and a long price) so a fresh checkout can re-prove the
# ratio after any `shards update`. Ratios are the signal; absolutes move with
# machine load.
require "csv"
require "../src/prism"

PATH    = "temp/bench/read_csv_probe.csv"
REPEATS = 5
ROWS    = (ARGV[0]?.try(&.to_i?) || 1_000_000).to_i
REGIONS = ["north", "south", "east", "west"]

def best_of(label : String, repeats : Int32, &) : Float64
  best = Time.measure { yield }
  (repeats - 1).times do
    GC.collect
    elapsed = Time.measure { yield }
    best = elapsed if elapsed < best
  end
  ms = best.total_milliseconds
  puts "#{label.ljust(52)} #{ms.round(1)} ms"
  ms
end

def generate(path : String, rows : Int32) : Nil
  Dir.mkdir_p(File.dirname(path))
  File.open(path, "w") do |io|
    io << "region,user_id,qty,price\n"
    rows.times do |index|
      # Deterministic, no Random: the same bytes on every machine.
      io << REGIONS[index % REGIONS.size] << ','
      io << (index.to_i64 * 7919) % 100_000 << ','
      io << (index.to_i64 * 37) % 1_000 << ','
      io << ((index.to_i64 * 618_033) % 100_000) / 1000.0 << '\n'
    end
  end
end

generate(PATH, ROWS)
header = File.read(PATH).each_line.first.chomp.split(',')
schema = Arrow::Schema.new(header.map { |name| Arrow::Field.new(name, Arrow::DataType.utf8, true) })
raw = File.read(PATH)

puts "file: #{PATH} (#{(File.size(PATH) / 1_048_576.0).round(1)} MiB, #{ROWS} rows), best of #{REPEATS}"
puts

reader_ms = best_of("arrow-cr reader, all-Utf8 schema", REPEATS) do
  Prism.read_csv(PATH, schema: schema)
end

typed = Arrow::Schema.new([
  Arrow::Field.new("region", Arrow::DataType.utf8, true),
  Arrow::Field.new("user_id", Arrow::DataType.int32, true),
  Arrow::Field.new("qty", Arrow::DataType.int32, true),
  Arrow::Field.new("price", Arrow::DataType.float64, true),
])
typed_ms = best_of("arrow-cr reader, typed schema (2 Int32, 1 Float64)", REPEATS) do
  Prism.read_csv(PATH, schema: typed)
end

stdlib_ms = best_of("stdlib CSV.parse + four StringArray builds", REPEATS) do
  rows = CSV.parse(raw)
  rows.shift # header
  header.size.times do |index|
    Arrow::StringArray.from_nullable(rows.map { |row| row[index] }).as(Arrow::ArrayBase)
  end
end

puts
puts "ratio (reader / stdlib): #{(reader_ms / stdlib_ms).round(2)}x"
puts "ratio (typed / all-Utf8): #{(typed_ms / reader_ms).round(2)}x"
puts "acceptance bar in the report: 1.25x for the first, 2x for the second"
