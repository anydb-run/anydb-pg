//! SQLSTATE literal constants, one per PostgreSQL 19 condition.

/// SQLSTATE `active_sql_transaction`.
pub const SQLSTATE_ACTIVE_SQL_TRANSACTION: &str = "25001";
/// SQLSTATE `admin_shutdown`.
pub const SQLSTATE_ADMIN_SHUTDOWN: &str = "57P01";
/// SQLSTATE `ambiguous_alias`.
pub const SQLSTATE_AMBIGUOUS_ALIAS: &str = "42P09";
/// SQLSTATE `ambiguous_column`.
pub const SQLSTATE_AMBIGUOUS_COLUMN: &str = "42702";
/// SQLSTATE `ambiguous_function`.
pub const SQLSTATE_AMBIGUOUS_FUNCTION: &str = "42725";
/// SQLSTATE `ambiguous_parameter`.
pub const SQLSTATE_AMBIGUOUS_PARAMETER: &str = "42P08";
/// SQLSTATE `array_subscript_error`.
pub const SQLSTATE_ARRAY_ELEMENT_ERROR: &str = "2202E";
/// SQLSTATE `array_subscript_error`.
pub const SQLSTATE_ARRAY_SUBSCRIPT_ERROR: &str = "2202E";
/// SQLSTATE `assert_failure`.
pub const SQLSTATE_ASSERT_FAILURE: &str = "P0004";
/// SQLSTATE `bad_copy_file_format`.
pub const SQLSTATE_BAD_COPY_FILE_FORMAT: &str = "22P04";
/// SQLSTATE `branch_transaction_already_active`.
pub const SQLSTATE_BRANCH_TRANSACTION_ALREADY_ACTIVE: &str = "25002";
/// SQLSTATE `cannot_coerce`.
pub const SQLSTATE_CANNOT_COERCE: &str = "42846";
/// SQLSTATE `cannot_connect_now`.
pub const SQLSTATE_CANNOT_CONNECT_NOW: &str = "57P03";
/// SQLSTATE `cant_change_runtime_param`.
pub const SQLSTATE_CANT_CHANGE_RUNTIME_PARAM: &str = "55P02";
/// SQLSTATE `cardinality_violation`.
pub const SQLSTATE_CARDINALITY_VIOLATION: &str = "21000";
/// SQLSTATE `case_not_found`.
pub const SQLSTATE_CASE_NOT_FOUND: &str = "20000";
/// SQLSTATE `character_not_in_repertoire`.
pub const SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE: &str = "22021";
/// SQLSTATE `check_violation`.
pub const SQLSTATE_CHECK_VIOLATION: &str = "23514";
/// SQLSTATE `collation_mismatch`.
pub const SQLSTATE_COLLATION_MISMATCH: &str = "42P21";
/// SQLSTATE `configuration_limit_exceeded`.
pub const SQLSTATE_CONFIGURATION_LIMIT_EXCEEDED: &str = "53400";
/// SQLSTATE `config_file_error`.
pub const SQLSTATE_CONFIG_FILE_ERROR: &str = "F0000";
/// SQLSTATE `connection_does_not_exist`.
pub const SQLSTATE_CONNECTION_DOES_NOT_EXIST: &str = "08003";
/// SQLSTATE `connection_exception`.
pub const SQLSTATE_CONNECTION_EXCEPTION: &str = "08000";
/// SQLSTATE `connection_failure`.
pub const SQLSTATE_CONNECTION_FAILURE: &str = "08006";
/// SQLSTATE `crash_shutdown`.
pub const SQLSTATE_CRASH_SHUTDOWN: &str = "57P02";
/// SQLSTATE `database_dropped`.
pub const SQLSTATE_DATABASE_DROPPED: &str = "57P04";
/// SQLSTATE `datatype_mismatch`.
pub const SQLSTATE_DATATYPE_MISMATCH: &str = "42804";
/// SQLSTATE `data_corrupted`.
pub const SQLSTATE_DATA_CORRUPTED: &str = "XX001";
/// SQLSTATE `data_exception`.
pub const SQLSTATE_DATA_EXCEPTION: &str = "22000";
/// SQLSTATE `datetime_field_overflow`.
pub const SQLSTATE_DATETIME_FIELD_OVERFLOW: &str = "22008";
/// SQLSTATE `datetime_field_overflow`.
pub const SQLSTATE_DATETIME_VALUE_OUT_OF_RANGE: &str = "22008";
/// SQLSTATE `datum_version_mismatch`.
pub const SQLSTATE_DATUM_VERSION_MISMATCH: &str = "22P07";
/// SQLSTATE `dependent_objects_still_exist`.
pub const SQLSTATE_DEPENDENT_OBJECTS_STILL_EXIST: &str = "2BP01";
/// SQLSTATE `dependent_privilege_descriptors_still_exist`.
pub const SQLSTATE_DEPENDENT_PRIVILEGE_DESCRIPTORS_STILL_EXIST: &str = "2B000";
/// SQLSTATE `diagnostics_exception`.
pub const SQLSTATE_DIAGNOSTICS_EXCEPTION: &str = "0Z000";
/// SQLSTATE `disk_full`.
pub const SQLSTATE_DISK_FULL: &str = "53100";
/// SQLSTATE `division_by_zero`.
pub const SQLSTATE_DIVISION_BY_ZERO: &str = "22012";
/// SQLSTATE `duplicate_alias`.
pub const SQLSTATE_DUPLICATE_ALIAS: &str = "42712";
/// SQLSTATE `duplicate_column`.
pub const SQLSTATE_DUPLICATE_COLUMN: &str = "42701";
/// SQLSTATE `duplicate_cursor`.
pub const SQLSTATE_DUPLICATE_CURSOR: &str = "42P03";
/// SQLSTATE `duplicate_database`.
pub const SQLSTATE_DUPLICATE_DATABASE: &str = "42P04";
/// SQLSTATE `duplicate_file`.
pub const SQLSTATE_DUPLICATE_FILE: &str = "58P02";
/// SQLSTATE `duplicate_function`.
pub const SQLSTATE_DUPLICATE_FUNCTION: &str = "42723";
/// SQLSTATE `duplicate_json_object_key_value`.
pub const SQLSTATE_DUPLICATE_JSON_OBJECT_KEY_VALUE: &str = "22030";
/// SQLSTATE `duplicate_object`.
pub const SQLSTATE_DUPLICATE_OBJECT: &str = "42710";
/// SQLSTATE `duplicate_prepared_statement`.
pub const SQLSTATE_DUPLICATE_PSTATEMENT: &str = "42P05";
/// SQLSTATE `duplicate_schema`.
pub const SQLSTATE_DUPLICATE_SCHEMA: &str = "42P06";
/// SQLSTATE `duplicate_table`.
pub const SQLSTATE_DUPLICATE_TABLE: &str = "42P07";
/// SQLSTATE `error_in_assignment`.
pub const SQLSTATE_ERROR_IN_ASSIGNMENT: &str = "22005";
/// SQLSTATE `escape_character_conflict`.
pub const SQLSTATE_ESCAPE_CHARACTER_CONFLICT: &str = "2200B";
/// SQLSTATE `exclusion_violation`.
pub const SQLSTATE_EXCLUSION_VIOLATION: &str = "23P01";
/// SQLSTATE `external_routine_exception`.
pub const SQLSTATE_EXTERNAL_ROUTINE_EXCEPTION: &str = "38000";
/// SQLSTATE `external_routine_invocation_exception`.
pub const SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION: &str = "39000";
/// SQLSTATE `containing_sql_not_permitted`.
pub const SQLSTATE_E_R_E_CONTAINING_SQL_NOT_PERMITTED: &str = "38001";
/// SQLSTATE `modifying_sql_data_not_permitted`.
pub const SQLSTATE_E_R_E_MODIFYING_SQL_DATA_NOT_PERMITTED: &str = "38002";
/// SQLSTATE `prohibited_sql_statement_attempted`.
pub const SQLSTATE_E_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED: &str = "38003";
/// SQLSTATE `reading_sql_data_not_permitted`.
pub const SQLSTATE_E_R_E_READING_SQL_DATA_NOT_PERMITTED: &str = "38004";
/// SQLSTATE `event_trigger_protocol_violated`.
pub const SQLSTATE_E_R_I_E_EVENT_TRIGGER_PROTOCOL_VIOLATED: &str = "39P03";
/// SQLSTATE `invalid_sqlstate_returned`.
pub const SQLSTATE_E_R_I_E_INVALID_SQLSTATE_RETURNED: &str = "39001";
/// SQLSTATE `null_value_not_allowed`.
pub const SQLSTATE_E_R_I_E_NULL_VALUE_NOT_ALLOWED: &str = "39004";
/// SQLSTATE `srf_protocol_violated`.
pub const SQLSTATE_E_R_I_E_SRF_PROTOCOL_VIOLATED: &str = "39P02";
/// SQLSTATE `trigger_protocol_violated`.
pub const SQLSTATE_E_R_I_E_TRIGGER_PROTOCOL_VIOLATED: &str = "39P01";
/// SQLSTATE `fdw_column_name_not_found`.
pub const SQLSTATE_FDW_COLUMN_NAME_NOT_FOUND: &str = "HV005";
/// SQLSTATE `fdw_dynamic_parameter_value_needed`.
pub const SQLSTATE_FDW_DYNAMIC_PARAMETER_VALUE_NEEDED: &str = "HV002";
/// SQLSTATE `fdw_error`.
pub const SQLSTATE_FDW_ERROR: &str = "HV000";
/// SQLSTATE `fdw_function_sequence_error`.
pub const SQLSTATE_FDW_FUNCTION_SEQUENCE_ERROR: &str = "HV010";
/// SQLSTATE `fdw_inconsistent_descriptor_information`.
pub const SQLSTATE_FDW_INCONSISTENT_DESCRIPTOR_INFORMATION: &str = "HV021";
/// SQLSTATE `fdw_invalid_attribute_value`.
pub const SQLSTATE_FDW_INVALID_ATTRIBUTE_VALUE: &str = "HV024";
/// SQLSTATE `fdw_invalid_column_name`.
pub const SQLSTATE_FDW_INVALID_COLUMN_NAME: &str = "HV007";
/// SQLSTATE `fdw_invalid_column_number`.
pub const SQLSTATE_FDW_INVALID_COLUMN_NUMBER: &str = "HV008";
/// SQLSTATE `fdw_invalid_data_type`.
pub const SQLSTATE_FDW_INVALID_DATA_TYPE: &str = "HV004";
/// SQLSTATE `fdw_invalid_data_type_descriptors`.
pub const SQLSTATE_FDW_INVALID_DATA_TYPE_DESCRIPTORS: &str = "HV006";
/// SQLSTATE `fdw_invalid_descriptor_field_identifier`.
pub const SQLSTATE_FDW_INVALID_DESCRIPTOR_FIELD_IDENTIFIER: &str = "HV091";
/// SQLSTATE `fdw_invalid_handle`.
pub const SQLSTATE_FDW_INVALID_HANDLE: &str = "HV00B";
/// SQLSTATE `fdw_invalid_option_index`.
pub const SQLSTATE_FDW_INVALID_OPTION_INDEX: &str = "HV00C";
/// SQLSTATE `fdw_invalid_option_name`.
pub const SQLSTATE_FDW_INVALID_OPTION_NAME: &str = "HV00D";
/// SQLSTATE `fdw_invalid_string_format`.
pub const SQLSTATE_FDW_INVALID_STRING_FORMAT: &str = "HV00A";
/// SQLSTATE `fdw_invalid_string_length_or_buffer_length`.
pub const SQLSTATE_FDW_INVALID_STRING_LENGTH_OR_BUFFER_LENGTH: &str = "HV090";
/// SQLSTATE `fdw_invalid_use_of_null_pointer`.
pub const SQLSTATE_FDW_INVALID_USE_OF_NULL_POINTER: &str = "HV009";
/// SQLSTATE `fdw_no_schemas`.
pub const SQLSTATE_FDW_NO_SCHEMAS: &str = "HV00P";
/// SQLSTATE `fdw_option_name_not_found`.
pub const SQLSTATE_FDW_OPTION_NAME_NOT_FOUND: &str = "HV00J";
/// SQLSTATE `fdw_out_of_memory`.
pub const SQLSTATE_FDW_OUT_OF_MEMORY: &str = "HV001";
/// SQLSTATE `fdw_reply_handle`.
pub const SQLSTATE_FDW_REPLY_HANDLE: &str = "HV00K";
/// SQLSTATE `fdw_schema_not_found`.
pub const SQLSTATE_FDW_SCHEMA_NOT_FOUND: &str = "HV00Q";
/// SQLSTATE `fdw_table_not_found`.
pub const SQLSTATE_FDW_TABLE_NOT_FOUND: &str = "HV00R";
/// SQLSTATE `fdw_too_many_handles`.
pub const SQLSTATE_FDW_TOO_MANY_HANDLES: &str = "HV014";
/// SQLSTATE `fdw_unable_to_create_execution`.
pub const SQLSTATE_FDW_UNABLE_TO_CREATE_EXECUTION: &str = "HV00L";
/// SQLSTATE `fdw_unable_to_create_reply`.
pub const SQLSTATE_FDW_UNABLE_TO_CREATE_REPLY: &str = "HV00M";
/// SQLSTATE `fdw_unable_to_establish_connection`.
pub const SQLSTATE_FDW_UNABLE_TO_ESTABLISH_CONNECTION: &str = "HV00N";
/// SQLSTATE `feature_not_supported`.
pub const SQLSTATE_FEATURE_NOT_SUPPORTED: &str = "0A000";
/// SQLSTATE `file_name_too_long`.
pub const SQLSTATE_FILE_NAME_TOO_LONG: &str = "58P03";
/// SQLSTATE `floating_point_exception`.
pub const SQLSTATE_FLOATING_POINT_EXCEPTION: &str = "22P01";
/// SQLSTATE `foreign_key_violation`.
pub const SQLSTATE_FOREIGN_KEY_VIOLATION: &str = "23503";
/// SQLSTATE `generated_always`.
pub const SQLSTATE_GENERATED_ALWAYS: &str = "428C9";
/// SQLSTATE `grouping_error`.
pub const SQLSTATE_GROUPING_ERROR: &str = "42803";
/// SQLSTATE `held_cursor_requires_same_isolation_level`.
pub const SQLSTATE_HELD_CURSOR_REQUIRES_SAME_ISOLATION_LEVEL: &str = "25008";
/// SQLSTATE `idle_in_transaction_session_timeout`.
pub const SQLSTATE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT: &str = "25P03";
/// SQLSTATE `idle_session_timeout`.
pub const SQLSTATE_IDLE_SESSION_TIMEOUT: &str = "57P05";
/// SQLSTATE `inappropriate_access_mode_for_branch_transaction`.
pub const SQLSTATE_INAPPROPRIATE_ACCESS_MODE_FOR_BRANCH_TRANSACTION: &str = "25003";
/// SQLSTATE `inappropriate_isolation_level_for_branch_transaction`.
pub const SQLSTATE_INAPPROPRIATE_ISOLATION_LEVEL_FOR_BRANCH_TRANSACTION: &str = "25004";
/// SQLSTATE `indeterminate_collation`.
pub const SQLSTATE_INDETERMINATE_COLLATION: &str = "42P22";
/// SQLSTATE `indeterminate_datatype`.
pub const SQLSTATE_INDETERMINATE_DATATYPE: &str = "42P18";
/// SQLSTATE `index_corrupted`.
pub const SQLSTATE_INDEX_CORRUPTED: &str = "XX002";
/// SQLSTATE `indicator_overflow`.
pub const SQLSTATE_INDICATOR_OVERFLOW: &str = "22022";
/// SQLSTATE `insufficient_privilege`.
pub const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
/// SQLSTATE `insufficient_resources`.
pub const SQLSTATE_INSUFFICIENT_RESOURCES: &str = "53000";
/// SQLSTATE `integrity_constraint_violation`.
pub const SQLSTATE_INTEGRITY_CONSTRAINT_VIOLATION: &str = "23000";
/// SQLSTATE `internal_error`.
pub const SQLSTATE_INTERNAL_ERROR: &str = "XX000";
/// SQLSTATE `interval_field_overflow`.
pub const SQLSTATE_INTERVAL_FIELD_OVERFLOW: &str = "22015";
/// SQLSTATE `invalid_argument_for_logarithm`.
pub const SQLSTATE_INVALID_ARGUMENT_FOR_LOG: &str = "2201E";
/// SQLSTATE `invalid_argument_for_nth_value_function`.
pub const SQLSTATE_INVALID_ARGUMENT_FOR_NTH_VALUE: &str = "22016";
/// SQLSTATE `invalid_argument_for_ntile_function`.
pub const SQLSTATE_INVALID_ARGUMENT_FOR_NTILE: &str = "22014";
/// SQLSTATE `invalid_argument_for_power_function`.
pub const SQLSTATE_INVALID_ARGUMENT_FOR_POWER_FUNCTION: &str = "2201F";
/// SQLSTATE `invalid_argument_for_sql_json_datetime_function`.
pub const SQLSTATE_INVALID_ARGUMENT_FOR_SQL_JSON_DATETIME_FUNCTION: &str = "22031";
/// SQLSTATE `invalid_argument_for_width_bucket_function`.
pub const SQLSTATE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION: &str = "2201G";
/// SQLSTATE `invalid_argument_for_xquery`.
pub const SQLSTATE_INVALID_ARGUMENT_FOR_XQUERY: &str = "10608";
/// SQLSTATE `invalid_authorization_specification`.
pub const SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION: &str = "28000";
/// SQLSTATE `invalid_binary_representation`.
pub const SQLSTATE_INVALID_BINARY_REPRESENTATION: &str = "22P03";
/// SQLSTATE `invalid_catalog_name`.
pub const SQLSTATE_INVALID_CATALOG_NAME: &str = "3D000";
/// SQLSTATE `invalid_character_value_for_cast`.
pub const SQLSTATE_INVALID_CHARACTER_VALUE_FOR_CAST: &str = "22018";
/// SQLSTATE `invalid_column_definition`.
pub const SQLSTATE_INVALID_COLUMN_DEFINITION: &str = "42611";
/// SQLSTATE `invalid_column_reference`.
pub const SQLSTATE_INVALID_COLUMN_REFERENCE: &str = "42P10";
/// SQLSTATE `invalid_cursor_definition`.
pub const SQLSTATE_INVALID_CURSOR_DEFINITION: &str = "42P11";
/// SQLSTATE `invalid_cursor_name`.
pub const SQLSTATE_INVALID_CURSOR_NAME: &str = "34000";
/// SQLSTATE `invalid_cursor_state`.
pub const SQLSTATE_INVALID_CURSOR_STATE: &str = "24000";
/// SQLSTATE `invalid_database_definition`.
pub const SQLSTATE_INVALID_DATABASE_DEFINITION: &str = "42P12";
/// SQLSTATE `invalid_datetime_format`.
pub const SQLSTATE_INVALID_DATETIME_FORMAT: &str = "22007";
/// SQLSTATE `invalid_escape_character`.
pub const SQLSTATE_INVALID_ESCAPE_CHARACTER: &str = "22019";
/// SQLSTATE `invalid_escape_octet`.
pub const SQLSTATE_INVALID_ESCAPE_OCTET: &str = "2200D";
/// SQLSTATE `invalid_escape_sequence`.
pub const SQLSTATE_INVALID_ESCAPE_SEQUENCE: &str = "22025";
/// SQLSTATE `invalid_foreign_key`.
pub const SQLSTATE_INVALID_FOREIGN_KEY: &str = "42830";
/// SQLSTATE `invalid_function_definition`.
pub const SQLSTATE_INVALID_FUNCTION_DEFINITION: &str = "42P13";
/// SQLSTATE `invalid_grantor`.
pub const SQLSTATE_INVALID_GRANTOR: &str = "0L000";
/// SQLSTATE `invalid_grant_operation`.
pub const SQLSTATE_INVALID_GRANT_OPERATION: &str = "0LP01";
/// SQLSTATE `invalid_indicator_parameter_value`.
pub const SQLSTATE_INVALID_INDICATOR_PARAMETER_VALUE: &str = "22010";
/// SQLSTATE `invalid_json_text`.
pub const SQLSTATE_INVALID_JSON_TEXT: &str = "22032";
/// SQLSTATE `invalid_name`.
pub const SQLSTATE_INVALID_NAME: &str = "42602";
/// SQLSTATE `invalid_object_definition`.
pub const SQLSTATE_INVALID_OBJECT_DEFINITION: &str = "42P17";
/// SQLSTATE `invalid_parameter_value`.
pub const SQLSTATE_INVALID_PARAMETER_VALUE: &str = "22023";
/// SQLSTATE `invalid_password`.
pub const SQLSTATE_INVALID_PASSWORD: &str = "28P01";
/// SQLSTATE `invalid_preceding_or_following_size`.
pub const SQLSTATE_INVALID_PRECEDING_OR_FOLLOWING_SIZE: &str = "22013";
/// SQLSTATE `invalid_prepared_statement_definition`.
pub const SQLSTATE_INVALID_PSTATEMENT_DEFINITION: &str = "42P14";
/// SQLSTATE `invalid_recursion`.
pub const SQLSTATE_INVALID_RECURSION: &str = "42P19";
/// SQLSTATE `invalid_regular_expression`.
pub const SQLSTATE_INVALID_REGULAR_EXPRESSION: &str = "2201B";
/// SQLSTATE `invalid_role_specification`.
pub const SQLSTATE_INVALID_ROLE_SPECIFICATION: &str = "0P000";
/// SQLSTATE `invalid_row_count_in_limit_clause`.
pub const SQLSTATE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE: &str = "2201W";
/// SQLSTATE `invalid_row_count_in_result_offset_clause`.
pub const SQLSTATE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE: &str = "2201X";
/// SQLSTATE `invalid_schema_definition`.
pub const SQLSTATE_INVALID_SCHEMA_DEFINITION: &str = "42P15";
/// SQLSTATE `invalid_schema_name`.
pub const SQLSTATE_INVALID_SCHEMA_NAME: &str = "3F000";
/// SQLSTATE `invalid_sql_json_subscript`.
pub const SQLSTATE_INVALID_SQL_JSON_SUBSCRIPT: &str = "22033";
/// SQLSTATE `invalid_sql_statement_name`.
pub const SQLSTATE_INVALID_SQL_STATEMENT_NAME: &str = "26000";
/// SQLSTATE `invalid_tablesample_argument`.
pub const SQLSTATE_INVALID_TABLESAMPLE_ARGUMENT: &str = "2202H";
/// SQLSTATE `invalid_tablesample_repeat`.
pub const SQLSTATE_INVALID_TABLESAMPLE_REPEAT: &str = "2202G";
/// SQLSTATE `invalid_table_definition`.
pub const SQLSTATE_INVALID_TABLE_DEFINITION: &str = "42P16";
/// SQLSTATE `invalid_text_representation`.
pub const SQLSTATE_INVALID_TEXT_REPRESENTATION: &str = "22P02";
/// SQLSTATE `invalid_time_zone_displacement_value`.
pub const SQLSTATE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE: &str = "22009";
/// SQLSTATE `invalid_transaction_initiation`.
pub const SQLSTATE_INVALID_TRANSACTION_INITIATION: &str = "0B000";
/// SQLSTATE `invalid_transaction_state`.
pub const SQLSTATE_INVALID_TRANSACTION_STATE: &str = "25000";
/// SQLSTATE `invalid_transaction_termination`.
pub const SQLSTATE_INVALID_TRANSACTION_TERMINATION: &str = "2D000";
/// SQLSTATE `invalid_use_of_escape_character`.
pub const SQLSTATE_INVALID_USE_OF_ESCAPE_CHARACTER: &str = "2200C";
/// SQLSTATE `invalid_xml_comment`.
pub const SQLSTATE_INVALID_XML_COMMENT: &str = "2200S";
/// SQLSTATE `invalid_xml_content`.
pub const SQLSTATE_INVALID_XML_CONTENT: &str = "2200N";
/// SQLSTATE `invalid_xml_document`.
pub const SQLSTATE_INVALID_XML_DOCUMENT: &str = "2200M";
/// SQLSTATE `invalid_xml_processing_instruction`.
pub const SQLSTATE_INVALID_XML_PROCESSING_INSTRUCTION: &str = "2200T";
/// SQLSTATE `in_failed_sql_transaction`.
pub const SQLSTATE_IN_FAILED_SQL_TRANSACTION: &str = "25P02";
/// SQLSTATE `io_error`.
pub const SQLSTATE_IO_ERROR: &str = "58030";
/// SQLSTATE `locator_exception`.
pub const SQLSTATE_LOCATOR_EXCEPTION: &str = "0F000";
/// SQLSTATE `lock_file_exists`.
pub const SQLSTATE_LOCK_FILE_EXISTS: &str = "F0001";
/// SQLSTATE `lock_not_available`.
pub const SQLSTATE_LOCK_NOT_AVAILABLE: &str = "55P03";
/// SQLSTATE `invalid_locator_specification`.
pub const SQLSTATE_L_E_INVALID_SPECIFICATION: &str = "0F001";
/// SQLSTATE `more_than_one_sql_json_item`.
pub const SQLSTATE_MORE_THAN_ONE_SQL_JSON_ITEM: &str = "22034";
/// SQLSTATE `most_specific_type_mismatch`.
pub const SQLSTATE_MOST_SPECIFIC_TYPE_MISMATCH: &str = "2200G";
/// SQLSTATE `name_too_long`.
pub const SQLSTATE_NAME_TOO_LONG: &str = "42622";
/// SQLSTATE `nonstandard_use_of_escape_character`.
pub const SQLSTATE_NONSTANDARD_USE_OF_ESCAPE_CHARACTER: &str = "22P06";
/// SQLSTATE `non_numeric_sql_json_item`.
pub const SQLSTATE_NON_NUMERIC_SQL_JSON_ITEM: &str = "22036";
/// SQLSTATE `non_unique_keys_in_a_json_object`.
pub const SQLSTATE_NON_UNIQUE_KEYS_IN_A_JSON_OBJECT: &str = "22037";
/// SQLSTATE `not_an_xml_document`.
pub const SQLSTATE_NOT_AN_XML_DOCUMENT: &str = "2200L";
/// SQLSTATE `not_null_violation`.
pub const SQLSTATE_NOT_NULL_VIOLATION: &str = "23502";
/// SQLSTATE `no_active_sql_transaction`.
pub const SQLSTATE_NO_ACTIVE_SQL_TRANSACTION: &str = "25P01";
/// SQLSTATE `no_active_sql_transaction_for_branch_transaction`.
pub const SQLSTATE_NO_ACTIVE_SQL_TRANSACTION_FOR_BRANCH_TRANSACTION: &str = "25005";
/// SQLSTATE `no_additional_dynamic_result_sets_returned`.
pub const SQLSTATE_NO_ADDITIONAL_DYNAMIC_RESULT_SETS_RETURNED: &str = "02001";
/// SQLSTATE `no_data`.
pub const SQLSTATE_NO_DATA: &str = "02000";
/// SQLSTATE `no_data_found`.
pub const SQLSTATE_NO_DATA_FOUND: &str = "P0002";
/// SQLSTATE `no_sql_json_item`.
pub const SQLSTATE_NO_SQL_JSON_ITEM: &str = "22035";
/// SQLSTATE `null_value_not_allowed`.
pub const SQLSTATE_NULL_VALUE_NOT_ALLOWED: &str = "22004";
/// SQLSTATE `null_value_no_indicator_parameter`.
pub const SQLSTATE_NULL_VALUE_NO_INDICATOR_PARAMETER: &str = "22002";
/// SQLSTATE `numeric_value_out_of_range`.
pub const SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE: &str = "22003";
/// SQLSTATE `object_in_use`.
pub const SQLSTATE_OBJECT_IN_USE: &str = "55006";
/// SQLSTATE `object_not_in_prerequisite_state`.
pub const SQLSTATE_OBJECT_NOT_IN_PREREQUISITE_STATE: &str = "55000";
/// SQLSTATE `operator_intervention`.
pub const SQLSTATE_OPERATOR_INTERVENTION: &str = "57000";
/// SQLSTATE `plpgsql_error`.
pub const SQLSTATE_PLPGSQL_ERROR: &str = "P0000";
/// SQLSTATE `program_limit_exceeded`.
pub const SQLSTATE_PROGRAM_LIMIT_EXCEEDED: &str = "54000";
/// SQLSTATE `protocol_violation`.
pub const SQLSTATE_PROTOCOL_VIOLATION: &str = "08P01";
/// SQLSTATE `query_canceled`.
pub const SQLSTATE_QUERY_CANCELED: &str = "57014";
/// SQLSTATE `raise_exception`.
pub const SQLSTATE_RAISE_EXCEPTION: &str = "P0001";
/// SQLSTATE `read_only_sql_transaction`.
pub const SQLSTATE_READ_ONLY_SQL_TRANSACTION: &str = "25006";
/// SQLSTATE `reserved_name`.
pub const SQLSTATE_RESERVED_NAME: &str = "42939";
/// SQLSTATE `restrict_violation`.
pub const SQLSTATE_RESTRICT_VIOLATION: &str = "23001";
/// SQLSTATE `savepoint_exception`.
pub const SQLSTATE_SAVEPOINT_EXCEPTION: &str = "3B000";
/// SQLSTATE `schema_and_data_statement_mixing_not_supported`.
pub const SQLSTATE_SCHEMA_AND_DATA_STATEMENT_MIXING_NOT_SUPPORTED: &str = "25007";
/// SQLSTATE `sequence_generator_limit_exceeded`.
pub const SQLSTATE_SEQUENCE_GENERATOR_LIMIT_EXCEEDED: &str = "2200H";
/// SQLSTATE `singleton_sql_json_item_required`.
pub const SQLSTATE_SINGLETON_SQL_JSON_ITEM_REQUIRED: &str = "22038";
/// SQLSTATE `sqlclient_unable_to_establish_sqlconnection`.
pub const SQLSTATE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION: &str = "08001";
/// SQLSTATE `sqlserver_rejected_establishment_of_sqlconnection`.
pub const SQLSTATE_SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION: &str = "08004";
/// SQLSTATE `sql_json_array_not_found`.
pub const SQLSTATE_SQL_JSON_ARRAY_NOT_FOUND: &str = "22039";
/// SQLSTATE `sql_json_item_cannot_be_cast_to_target_type`.
pub const SQLSTATE_SQL_JSON_ITEM_CANNOT_BE_CAST_TO_TARGET_TYPE: &str = "2203G";
/// SQLSTATE `sql_json_member_not_found`.
pub const SQLSTATE_SQL_JSON_MEMBER_NOT_FOUND: &str = "2203A";
/// SQLSTATE `sql_json_number_not_found`.
pub const SQLSTATE_SQL_JSON_NUMBER_NOT_FOUND: &str = "2203B";
/// SQLSTATE `sql_json_object_not_found`.
pub const SQLSTATE_SQL_JSON_OBJECT_NOT_FOUND: &str = "2203C";
/// SQLSTATE `sql_json_scalar_required`.
pub const SQLSTATE_SQL_JSON_SCALAR_REQUIRED: &str = "2203F";
/// SQLSTATE `sql_routine_exception`.
pub const SQLSTATE_SQL_ROUTINE_EXCEPTION: &str = "2F000";
/// SQLSTATE `sql_statement_not_yet_complete`.
pub const SQLSTATE_SQL_STATEMENT_NOT_YET_COMPLETE: &str = "03000";
/// SQLSTATE `stacked_diagnostics_accessed_without_active_handler`.
pub const SQLSTATE_STACKED_DIAGNOSTICS_ACCESSED_WITHOUT_ACTIVE_HANDLER: &str = "0Z002";
/// SQLSTATE `string_data_length_mismatch`.
pub const SQLSTATE_STRING_DATA_LENGTH_MISMATCH: &str = "22026";
/// SQLSTATE `string_data_right_truncation`.
pub const SQLSTATE_STRING_DATA_RIGHT_TRUNCATION: &str = "22001";
/// SQLSTATE `substring_error`.
pub const SQLSTATE_SUBSTRING_ERROR: &str = "22011";
/// SQLSTATE `successful_completion`.
pub const SQLSTATE_SUCCESSFUL_COMPLETION: &str = "00000";
/// SQLSTATE `syntax_error`.
pub const SQLSTATE_SYNTAX_ERROR: &str = "42601";
/// SQLSTATE `syntax_error_or_access_rule_violation`.
pub const SQLSTATE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION: &str = "42000";
/// SQLSTATE `system_error`.
pub const SQLSTATE_SYSTEM_ERROR: &str = "58000";
/// SQLSTATE `invalid_savepoint_specification`.
pub const SQLSTATE_S_E_INVALID_SPECIFICATION: &str = "3B001";
/// SQLSTATE `function_executed_no_return_statement`.
pub const SQLSTATE_S_R_E_FUNCTION_EXECUTED_NO_RETURN_STATEMENT: &str = "2F005";
/// SQLSTATE `modifying_sql_data_not_permitted`.
pub const SQLSTATE_S_R_E_MODIFYING_SQL_DATA_NOT_PERMITTED: &str = "2F002";
/// SQLSTATE `prohibited_sql_statement_attempted`.
pub const SQLSTATE_S_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED: &str = "2F003";
/// SQLSTATE `reading_sql_data_not_permitted`.
pub const SQLSTATE_S_R_E_READING_SQL_DATA_NOT_PERMITTED: &str = "2F004";
/// SQLSTATE `too_many_arguments`.
pub const SQLSTATE_TOO_MANY_ARGUMENTS: &str = "54023";
/// SQLSTATE `too_many_columns`.
pub const SQLSTATE_TOO_MANY_COLUMNS: &str = "54011";
/// SQLSTATE `too_many_connections`.
pub const SQLSTATE_TOO_MANY_CONNECTIONS: &str = "53300";
/// SQLSTATE `too_many_json_array_elements`.
pub const SQLSTATE_TOO_MANY_JSON_ARRAY_ELEMENTS: &str = "2203D";
/// SQLSTATE `too_many_json_object_members`.
pub const SQLSTATE_TOO_MANY_JSON_OBJECT_MEMBERS: &str = "2203E";
/// SQLSTATE `too_many_rows`.
pub const SQLSTATE_TOO_MANY_ROWS: &str = "P0003";
/// SQLSTATE `transaction_resolution_unknown`.
pub const SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN: &str = "08007";
/// SQLSTATE `transaction_rollback`.
pub const SQLSTATE_TRANSACTION_ROLLBACK: &str = "40000";
/// SQLSTATE `transaction_timeout`.
pub const SQLSTATE_TRANSACTION_TIMEOUT: &str = "25P04";
/// SQLSTATE `triggered_action_exception`.
pub const SQLSTATE_TRIGGERED_ACTION_EXCEPTION: &str = "09000";
/// SQLSTATE `triggered_data_change_violation`.
pub const SQLSTATE_TRIGGERED_DATA_CHANGE_VIOLATION: &str = "27000";
/// SQLSTATE `trim_error`.
pub const SQLSTATE_TRIM_ERROR: &str = "22027";
/// SQLSTATE `deadlock_detected`.
pub const SQLSTATE_T_R_DEADLOCK_DETECTED: &str = "40P01";
/// SQLSTATE `transaction_integrity_constraint_violation`.
pub const SQLSTATE_T_R_INTEGRITY_CONSTRAINT_VIOLATION: &str = "40002";
/// SQLSTATE `serialization_failure`.
pub const SQLSTATE_T_R_SERIALIZATION_FAILURE: &str = "40001";
/// SQLSTATE `statement_completion_unknown`.
pub const SQLSTATE_T_R_STATEMENT_COMPLETION_UNKNOWN: &str = "40003";
/// SQLSTATE `undefined_column`.
pub const SQLSTATE_UNDEFINED_COLUMN: &str = "42703";
/// SQLSTATE `invalid_cursor_name`.
pub const SQLSTATE_UNDEFINED_CURSOR: &str = "34000";
/// SQLSTATE `invalid_catalog_name`.
pub const SQLSTATE_UNDEFINED_DATABASE: &str = "3D000";
/// SQLSTATE `undefined_file`.
pub const SQLSTATE_UNDEFINED_FILE: &str = "58P01";
/// SQLSTATE `undefined_function`.
pub const SQLSTATE_UNDEFINED_FUNCTION: &str = "42883";
/// SQLSTATE `undefined_object`.
pub const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";
/// SQLSTATE `undefined_parameter`.
pub const SQLSTATE_UNDEFINED_PARAMETER: &str = "42P02";
/// SQLSTATE `invalid_sql_statement_name`.
pub const SQLSTATE_UNDEFINED_PSTATEMENT: &str = "26000";
/// SQLSTATE `invalid_schema_name`.
pub const SQLSTATE_UNDEFINED_SCHEMA: &str = "3F000";
/// SQLSTATE `undefined_table`.
pub const SQLSTATE_UNDEFINED_TABLE: &str = "42P01";
/// SQLSTATE `unique_violation`.
pub const SQLSTATE_UNIQUE_VIOLATION: &str = "23505";
/// SQLSTATE `unsafe_new_enum_value_usage`.
pub const SQLSTATE_UNSAFE_NEW_ENUM_VALUE_USAGE: &str = "55P04";
/// SQLSTATE `unterminated_c_string`.
pub const SQLSTATE_UNTERMINATED_C_STRING: &str = "22024";
/// SQLSTATE `untranslatable_character`.
pub const SQLSTATE_UNTRANSLATABLE_CHARACTER: &str = "22P05";
/// SQLSTATE `warning`.
pub const SQLSTATE_WARNING: &str = "01000";
/// SQLSTATE `deprecated_feature`.
pub const SQLSTATE_WARNING_DEPRECATED_FEATURE: &str = "01P01";
/// SQLSTATE `dynamic_result_sets_returned`.
pub const SQLSTATE_WARNING_DYNAMIC_RESULT_SETS_RETURNED: &str = "0100C";
/// SQLSTATE `implicit_zero_bit_padding`.
pub const SQLSTATE_WARNING_IMPLICIT_ZERO_BIT_PADDING: &str = "01008";
/// SQLSTATE `null_value_eliminated_in_set_function`.
pub const SQLSTATE_WARNING_NULL_VALUE_ELIMINATED_IN_SET_FUNCTION: &str = "01003";
/// SQLSTATE `privilege_not_granted`.
pub const SQLSTATE_WARNING_PRIVILEGE_NOT_GRANTED: &str = "01007";
/// SQLSTATE `privilege_not_revoked`.
pub const SQLSTATE_WARNING_PRIVILEGE_NOT_REVOKED: &str = "01006";
/// SQLSTATE `string_data_right_truncation`.
pub const SQLSTATE_WARNING_STRING_DATA_RIGHT_TRUNCATION: &str = "01004";
/// SQLSTATE `windowing_error`.
pub const SQLSTATE_WINDOWING_ERROR: &str = "42P20";
/// SQLSTATE `with_check_option_violation`.
pub const SQLSTATE_WITH_CHECK_OPTION_VIOLATION: &str = "44000";
/// SQLSTATE `wrong_object_type`.
pub const SQLSTATE_WRONG_OBJECT_TYPE: &str = "42809";
/// SQLSTATE `zero_length_character_string`.
pub const SQLSTATE_ZERO_LENGTH_CHARACTER_STRING: &str = "2200F";
