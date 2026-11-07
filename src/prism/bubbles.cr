require "bubbles/table"

module Prism
  # `Bubbles::Table` models built from a frame — the interactive counterpart to
  # `DataFrame#to_styled`.
  #
  # Opt-in, like `Prism::Styled`: `bubbles` is a *development* dependency of this
  # shard, so a consumer adds it to their own `shard.yml` and
  # `require "prism/bubbles"`. Nothing in `to_s`/`inspect` or the default
  # `require "prism"` touches it.
  #
  # The cells are `Prism::Display.grid`'s, so the widget shows exactly what
  # `to_s` shows — the same escaping (a cell with a newline cannot break a row),
  # the same `null`, the same `max_string` truncation — and the column widths use
  # the terminal display width (`Ansi.string_width`), so wide and combining
  # characters line up. Unlike the text renderers this keeps **every** row: the
  # table's viewport scrolls, so a head/tail window would hide rows the user can
  # reach.
  module BubblesTable
    extend self

    # Horizontal space `Bubbles::Table.default_styles` gives each cell (its
    # `cell` style pads one column on each side).
    CELL_PADDING = 2

    def build(
      frame : DataFrame,
      *,
      max_string : Int32 = Display::DEFAULT_MAX_STRING,
      max_cols : Int32 = Display::DEFAULT_MAX_COLS,
      dtypes : Bool = false,
      width : Int32? = nil,
      height : Int32? = nil,
      focus : Bool = true,
    ) : Bubbles::Table::Model
      grid = Display.grid(
        frame,
        max_rows: Int32::MAX,
        max_cols: max_cols,
        max_string: max_string,
      )

      widths = grid.headers.map_with_index do |header, index|
        widest = Ansi.string_width(header)
        if dtypes && (label = grid.dtypes[index]?)
          widest = Math.max(widest, Ansi.string_width(label))
        end
        grid.rows.each do |row|
          widest = Math.max(widest, Ansi.string_width(row[index]))
        end
        widest
      end

      columns = grid.headers.map_with_index do |header, index|
        Bubbles::Table::Column.new(title: header, width: widths[index])
      end
      rows = dtypes ? grid.body_rows : grid.rows

      model = Bubbles::Table.new
      model.set_columns(columns)
      model.set_rows(rows)
      # Without a viewport width the widget renders its header and nothing else,
      # so the content width is the default rather than zero.
      model.set_width(width || (widths.sum + CELL_PADDING * widths.size))
      # Set after the columns: the header height is subtracted from the widget's
      # height to size the viewport.
      model.set_height(height) if height
      focus ? model.focus : model.blur
      model
    end
  end

  class DataFrame
    # An interactive `Bubbles::Table` model over this frame. Requires
    # `require "prism/bubbles"`.
    def to_bubbles_table(**options) : Bubbles::Table::Model
      BubblesTable.build(self, **options)
    end
  end
end
