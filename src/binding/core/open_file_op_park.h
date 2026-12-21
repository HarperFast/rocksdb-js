#ifndef __CORE_OPEN_FILE_OP_PARK_H__
#define __CORE_OPEN_FILE_OP_PARK_H__

#include "rocksdb/env.h"

namespace rocksdb_js {

/**
 * Test seam (`ROCKSDB_JS_OPEN_FILE_OP_PARK=N`): an Env whose file system parks
 * the calling thread before the process's Nth mutating file operation (create,
 * append, truncate, rename, link, delete, mkdir, lock), after writing one
 * `parked before file operation N: <operation> <file>` line to stderr. The
 * park ends when the file named by `ROCKSDB_JS_OPEN_FILE_OP_PARK_RELEASE`
 * exists, or never. It does not end the process: a fixture's parent kills the
 * child there, which is a kill at that file system call. Never freed, for the
 * reason `openLockCheckEnv()` is not.
 */
rocksdb::Env* openFileOpParkEnv();

} // namespace rocksdb_js

#endif
