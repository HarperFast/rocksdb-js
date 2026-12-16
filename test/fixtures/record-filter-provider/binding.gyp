{
	# A stand-in for another application's addon: it links neither rocksdb-js nor RocksDB, and hands
	# rocksdb-js a record filter through include/rocksdb_js_record_filter.h alone.
	'targets': [
		{
			'target_name': 'record_filter_provider',
			'sources': [
				'header_rules.c',
				'provider.cc',
			],
			'include_dirs': [
				'../../../include',
			],
			'defines': [
				'NAPI_VERSION=8',
			],
		},
		{
			# Plain C, so that the loader unloads it with the last env that used it.
			'target_name': 'record_filter_unloadable_provider',
			'sources': [
				'unloadable_provider.c',
			],
			'include_dirs': [
				'../../../include',
			],
			'defines': [
				'NAPI_VERSION=8',
			],
		},
	],
}
