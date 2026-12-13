defmodule Mix.Tasks.Mongo.Gen.MigrationTest do
  use ExUnit.Case, async: false
  use Patch

  test "does not create migration files inside the driver dependency" do
    dependency_path =
      Path.join(System.tmp_dir!(), "mongodb-driver-migration-test-#{System.unique_integer([:positive])}")

    patch(Mongo.Migration, :get_config, fn ->
      [otp_app: :mongodb_driver, topology: :mongo, path: "migrations"]
    end)

    patch(Mix.Project, :config, fn -> [app: :my_app] end)
    patch(Mix.Project, :deps_paths, fn -> %{mongodb_driver: dependency_path} end)

    assert_raise Mix.Error, ~r/Cannot generate a migration under dependency :mongodb_driver/, fn ->
      Mix.Tasks.Mongo.Gen.Migration.run(["add_indexes"])
    end

    refute File.exists?(dependency_path)
  end
end
