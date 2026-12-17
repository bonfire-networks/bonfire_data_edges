defmodule Bonfire.Data.Edges.Edge do
  use Needle.Mixin,
    otp_app: :bonfire_data_edges,
    source: "bonfire_data_edges_edge"

  alias Bonfire.Data.Edges.Edge
  alias Ecto.Changeset
  alias Needle.Pointer

  mixin_schema do
    # primary key matches the Activity (eg. the Request, Follow, etc)

    # the who (eg. a user)
    belongs_to(:subject, Pointer)

    # what kind of action (eg. table_id of Like, Follow, ...) NOTE: this points to Pointer and not Table so despite it's name can also be used to point to other things like a Post or User if needed
    belongs_to(:table, Pointer)

    # the what (eg. a specific post)
    belongs_to(:object, Pointer)
  end

  @cast [:subject_id, :object_id, :table_id]
  @required @cast

  def changeset(edge \\ %Edge{}, params) do
    edge
    |> Changeset.cast(params, @cast)
    |> Changeset.validate_required(@required)
    # |> Changeset.cast_assoc(:subject)
    # |> Changeset.cast_assoc(:object)
    |> Changeset.assoc_constraint(:subject)
    |> Changeset.assoc_constraint(:object)
    |> Changeset.assoc_constraint(:table)
    |> Changeset.unique_constraint([:subject_id, :object_id, :table_id])

    # |> Map.put(:repo_opts, [on_conflict: :replace_all, conflict_target: [:subject_id, :object_id, :table_id]])
  end
end

defmodule Bonfire.Data.Edges.Edge.Migration do
  @moduledoc false
  import Ecto.Migration
  import Needle.Migration
  alias Bonfire.Data.Edges.Edge

  @edge_table Edge.__schema__(:source)

  # create_edge_table/{0,1}

  defp make_edge_table(exprs) do
    quote do
      import Needle.Migration

      Needle.Migration.create_mixin_table Bonfire.Data.Edges.Edge do
        add_pointer(:subject_id, :strong, Needle.Pointer, null: false)
        add_pointer(:object_id, :strong, Needle.Pointer, null: false)
        add_pointer(:table_id, :strong, Needle.Pointer, null: false)

        unquote_splicing(exprs)
      end
    end
  end

  defmacro create_edge_table(), do: make_edge_table([])
  defmacro create_edge_table(do: {_, _, body}), do: make_edge_table(body)

  # drop_edge_table/0

  def drop_edge_table(), do: drop_mixin_table(Edge)

  def migrate_edge_subject_index(dir \\ direction(), opts \\ [])

  def migrate_edge_subject_index(:up, opts),
    do: create_if_not_exists(index(@edge_table, [:subject_id], opts))

  def migrate_edge_subject_index(:down, opts),
    do: drop_if_exists(index(@edge_table, [:subject_id], opts))

  def migrate_edge_object_index(dir \\ direction(), opts \\ [])

  def migrate_edge_object_index(:up, opts),
    do: create_if_not_exists(index(@edge_table, [:object_id], opts))

  def migrate_edge_object_index(:down, opts),
    do: drop_if_exists(index(@edge_table, [:object_id], opts))

  def migrate_edge_table_index(dir \\ direction(), opts \\ [])

  def migrate_edge_table_index(:up, opts),
    do: create_if_not_exists(index(@edge_table, [:table_id], opts))

  def migrate_edge_table_index(:down, opts),
    do: drop_if_exists(index(@edge_table, [:table_id], opts))

  @doc "Index to look up the edges of an object of given kinds (eg. the likes and boosts of a post) in one scan, instead of scanning all the object's edges and filtering by kind. Pass `concurrently: true` (outside a transaction) to build it on a table with rows."
  def migrate_edge_object_table_index(dir \\ direction(), opts \\ [])

  def migrate_edge_object_table_index(:up, opts),
    do: create_if_not_exists(index(@edge_table, [:object_id, :table_id], opts))

  def migrate_edge_object_table_index(:down, opts),
    do: drop_if_exists(index(@edge_table, [:object_id, :table_id], opts))

  # migrate_edge/{0,1}

  defp me(:up) do
    quote do
      Bonfire.Data.Edges.Edge.Migration.create_edge_table()
      Bonfire.Data.Edges.Edge.Migration.migrate_edge_subject_index()
      Bonfire.Data.Edges.Edge.Migration.migrate_edge_object_index()
      Bonfire.Data.Edges.Edge.Migration.migrate_edge_table_index()
      Bonfire.Data.Edges.Edge.Migration.migrate_edge_object_table_index()
    end
  end

  defp me(:down) do
    quote do
      Bonfire.Data.Edges.Edge.Migration.migrate_edge_object_table_index()
      Bonfire.Data.Edges.Edge.Migration.migrate_edge_table_index()
      Bonfire.Data.Edges.Edge.Migration.migrate_edge_object_index()
      Bonfire.Data.Edges.Edge.Migration.migrate_edge_subject_index()
      Bonfire.Data.Edges.Edge.Migration.drop_edge_table()
    end
  end

  defmacro migrate_edge() do
    quote do
      if direction() == :up,
        do: unquote(me(:up)),
        else: unquote(me(:down))
    end
  end

  defmacro migrate_edge(dir), do: me(dir)

  @doc "Define a unique index if you don't want duplicate edges of a specific type"
  def migrate_type_unique_index(dir \\ direction(), schema)

  def migrate_type_unique_index(:up, schema) do
    name = schema.__schema__(:source)
    id = table_uuid(schema)

    create_if_not_exists(
      unique_index(@edge_table, [:subject_id, :object_id, :table_id],
        where: "table_id = '#{id}'",
        name: "#{@edge_table}_#{name}_unique_index"
      )
    )
  end

  def migrate_type_unique_index(:down, schema) do
    name = schema.__schema__(:source)

    drop_if_exists(
      unique_index(@edge_table, [:subject_id, :object_id, :table_id],
        name: "#{@edge_table}_#{name}_unique_index"
      )
    )
  end

  @doc "Define a unique index if you want at most one edge between a subject and an object across a set of types (eg. one answer out of several). `types` are schemas or table ids. Unlike `migrate_type_unique_index/2`, `table_id` is not part of the index, so an edge of another type in the set clashes."
  def migrate_one_of_types_unique_index(dir \\ direction(), name, types)

  def migrate_one_of_types_unique_index(:up, name, types) do
    ids = Enum.map_join(types, ", ", &"'#{table_uuid(&1)}'")

    create_if_not_exists(
      unique_index(@edge_table, [:subject_id, :object_id],
        where: "table_id IN (#{ids})",
        name: "#{@edge_table}_#{name}_unique_index"
      )
    )
  end

  def migrate_one_of_types_unique_index(:down, name, _types) do
    drop_if_exists(
      unique_index(@edge_table, [:subject_id, :object_id],
        name: "#{@edge_table}_#{name}_unique_index"
      )
    )
  end

  defp table_uuid(schema) when is_atom(schema), do: table_uuid(schema.__pointers__(:table_id))

  defp table_uuid(id) when is_binary(id) do
    id
    |> Needle.ULID.dump()
    |> elem(1)
    |> Ecto.UUID.cast!()
  end
end
