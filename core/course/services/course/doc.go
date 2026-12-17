// Package course owns courses, versions, modules, and lessons — the content
// tree and its lifecycle (RFC §4.3). Versions are immutable snapshots;
// publishing operates on a draft and atomically swaps a pointer on success
// (ADR-0010) — nothing a student can observe changes until that swap
// commits.
//
// Importers name it coursesvc.
package course
