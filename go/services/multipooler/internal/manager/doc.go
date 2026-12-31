// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package manager implements the core MultipoolerManager business logic.
//
// # Keep feature state out of MultipoolerManager
//
// MultipoolerManager should own only the pooler's lifecycle (open, close,
// readiness, shutdown), the action lock, and the components it delegates to.
// Many of its fields and methods predate this rule; don't add to them. When a
// feature needs new state:
//
//   - Give it its own type, preferably in its own subpackage. The manager holds
//     one field for it, not one field per piece of state.
//   - Let that type protect its own state with its own lock or atomics, not the
//     manager's mu. The action lock still decides which action may run; it
//     doesn't replace the type's own locking.
//   - Pass in only what it needs (a query service, a logger, a narrow
//     interface), not a pointer to MultipoolerManager.
//
// consensus.ConsensusManager and backup.Engine are examples to follow.
package manager
