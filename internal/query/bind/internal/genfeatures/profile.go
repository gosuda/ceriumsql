package main

import "fmt"

func validateFeature(entry feature) error {
	disposition := "unsupported"
	state := "0A000"
	switch entry.ID {
	case "server_transport", "cluster_admin", "authorization", "external_code",
		"foreign_data", "replication", "prepared_transactions", "weaker_isolation",
		"notifications", "server_io", "xml", "locale_providers", "physical_storage",
		"non_btree_indexes", "advanced_exclusion", "rewrite_hooks", "physical_maintenance",
		"server_observability", "aggregate_or_replace", "session_state",
		"write_descriptor_expansion", "datetime_fields", "encoding_conversion",
		"anonymous_record", "composite_routine_dependency", "updatable_view_columns",
		"view_instead_of_mix", "target_srf", "list_partition_key_arity",
		"identity_sequence_ownership", "statistics_catalog_mutation",
		"index_key_ordering", "text_search_parser", "multidim_array_remove",
		"partitioned_unique_key", "inherited_constraint_recursion",
		"gin_index_limits", "jsonpath_timezone":
	case "required_sql":
		disposition, state = "required", ""
	case "psql_commands":
		disposition, state = "client_command", ""
	default:
		return fmt.Errorf("%w: unknown feature %s", errInvalidManifest, entry.ID)
	}
	if entry.Disposition != disposition || entry.SQLState != state {
		return fmt.Errorf("%w: changed disposition for %s", errInvalidManifest, entry.ID)
	}
	return nil
}
