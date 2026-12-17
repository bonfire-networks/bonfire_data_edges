defmodule Bonfire.Data.Edges.Repo.Migrations.AddEdgeObjectTableIndex do
  @moduledoc false
  use Ecto.Migration

  # CONCURRENTLY cannot run inside a transaction, and the migration lock also opens one
  @disable_ddl_transaction true
  @disable_migration_lock true

  defp opts do
    if System.get_env("DB_MIGRATE_INDEXES_CONCURRENTLY") != "false",
      do: [concurrently: true],
      else: []
  end

  def up do
    Bonfire.Data.Edges.Edge.Migration.migrate_edge_object_table_index(:up, opts())
  end

  def down do
    Bonfire.Data.Edges.Edge.Migration.migrate_edge_object_table_index(:down, opts())
  end
end
