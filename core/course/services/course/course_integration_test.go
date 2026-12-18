//go:build integration

package course_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

func TestCreate_SlugIsMadeFromTheTitleAndUnique(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := coursesvc.NewService(env.DB)
	in := coursesvc.NewCourse{Title: "Go in Depth!", Level: domain.LevelBeginner, CategoryID: coursetest.Engineering}
	a, draft, err := svc.Create(ctx, uuid.New(), in)
	require.NoError(t, err)
	require.Equal(t, "go-in-depth", a.Slug)
	require.Equal(t, domain.SlotDraft, draft.Slot)
	b, _, err := svc.Create(ctx, uuid.New(), in)
	require.NoError(t, err)
	require.NotEqual(t, a.Slug, b.Slug)
	require.Contains(t, b.Slug, "go-in-depth-")

	_, _, err = svc.Create(ctx, uuid.New(), coursesvc.NewCourse{Title: "X", Level: "expert", CategoryID: coursetest.Engineering})
	require.Error(t, err)
	_, _, err = svc.Create(ctx, uuid.New(), coursesvc.NewCourse{Title: "X", Level: domain.LevelBeginner, CategoryID: uuid.New()})
	require.ErrorIs(t, err, domain.ErrCategoryNotFound)
	zero := 0
	_, _, err = svc.Create(ctx, uuid.New(), coursesvc.NewCourse{Title: "X", Level: domain.LevelBeginner, CategoryID: coursetest.Engineering, EnrollmentLimit: &zero})
	require.Error(t, err)
}

func TestSlugify(t *testing.T) {
	for in, want := range map[string]string{
		"Go in Depth!":                         "go-in-depth",
		"  Café — Résumé  ":                    "cafe-resume",
		"日本語":                                  "course",
		"01937000-0000-7000-8000-000000000001": "01937000-0000-7000-8000-000000000001-course",
	} {
		require.Equal(t, want, coursesvc.Slugify(in), in)
	}
}

// Only the owner edits; another instructor and an admin get 404 on writes, an
// admin may read the owner's view.
func TestOwnership(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := coursesvc.NewService(env.DB)
	owner := uuid.New()
	c, _ := coursetest.Course(t, env.DB, owner, "Owned")
	other := coursesvc.Caller{UserID: uuid.New()}
	admin := coursesvc.Caller{UserID: uuid.New(), Admin: true}

	_, err := svc.UpdateDraft(ctx, other, c.ID, coursesvc.DraftMeta{Title: "x", Level: domain.LevelBeginner})
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
	_, err = svc.UpdateSettings(ctx, admin, c.ID, coursesvc.Settings{CategoryID: coursetest.Medical})
	require.ErrorIs(t, err, domain.ErrCourseNotFound, "admins may look, never change")
	_, err = svc.View(ctx, other, c.ID)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
	view, err := svc.View(ctx, admin, c.ID)
	require.NoError(t, err)
	require.NotNil(t, view.Draft)
	require.Nil(t, view.Live)

	limit := 30
	updated, err := svc.UpdateSettings(ctx, coursesvc.Caller{UserID: owner}, c.ID, coursesvc.Settings{CategoryID: coursetest.Medical, EnrollmentLimit: &limit})
	require.NoError(t, err)
	require.Equal(t, coursetest.Medical, updated.CategoryID)
	require.Equal(t, 30, *updated.EnrollmentLimit)
}

// Modules and lessons keep clean positions; a lesson moved to another module
// keeps its lesson_key.
func TestDraftContent_PositionsAndMoves(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := coursesvc.NewService(env.DB)
	owner := coursesvc.Caller{UserID: uuid.New()}
	c, first := coursetest.Course(t, env.DB, owner.UserID, "Positions")

	m2, err := svc.AddModule(ctx, owner, c.ID, "Module 2", 99) // past the end: appended
	require.NoError(t, err)
	require.Equal(t, 1, m2.Position)
	m0, err := svc.AddModule(ctx, owner, c.ID, "Intro", 0) // at the front: the others move down
	require.NoError(t, err)
	require.Equal(t, 0, m0.Position)

	view, err := svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	var titles []string
	for _, m := range view.Draft.Modules {
		titles = append(titles, m.Title)
	}
	require.Equal(t, []string{"Intro", "Module 1", "Module 2"}, titles)

	moved, err := svc.UpdateModule(ctx, owner, m0.ID, coursesvc.ModuleChange{Position: intp(2)})
	require.NoError(t, err)
	require.Equal(t, 2, moved.Position)

	// A second lesson, then move the first one into Module 2.
	_, err = svc.AddLesson(ctx, owner, first.ModuleID, coursesvc.NewLesson{Title: "Lesson 2", ContentType: domain.ContentVideo})
	require.NoError(t, err)
	l, err := svc.UpdateLesson(ctx, owner, first.ID, coursesvc.LessonChange{ModuleID: &m2.ID, Position: intp(0)})
	require.NoError(t, err)
	require.Equal(t, m2.ID, l.ModuleID)
	require.Equal(t, first.LessonKey, l.LessonKey, "a moved lesson keeps its key")
	var lessonPositions []int
	require.NoError(t, env.DB.Raw(`SELECT position FROM lessons WHERE module_id = ? ORDER BY position`, first.ModuleID).Scan(&lessonPositions).Error)
	require.Equal(t, []int{0}, lessonPositions, "the gap closed")

	edited, err := svc.UpdateLesson(ctx, owner, first.ID, coursesvc.LessonChange{Title: strp("Renamed"), Content: rawp(`{"body":"new"}`)})
	require.NoError(t, err)
	require.Equal(t, "Renamed", edited.Title)
	require.JSONEq(t, `{"body":"new"}`, string(edited.Content))

	require.NoError(t, svc.DeleteLesson(ctx, owner, first.ID))
	require.NoError(t, svc.DeleteModule(ctx, owner, m2.ID))
	var modulePositions []int
	require.NoError(t, env.DB.Raw(`SELECT position FROM modules m JOIN course_versions v ON v.id = m.version_id WHERE v.course_id = ? ORDER BY position`, c.ID).Scan(&modulePositions).Error)
	require.Equal(t, []int{0, 1}, modulePositions)

	_, err = svc.AddLesson(ctx, owner, m0.ID, coursesvc.NewLesson{Title: "Bad", ContentType: "audio"})
	require.Error(t, err)
	_, err = svc.AddLesson(ctx, owner, m0.ID, coursesvc.NewLesson{Title: "Bad", ContentType: domain.ContentText, Content: json.RawMessage(`{not json`)})
	require.Error(t, err)
}

// While a publish runs on the draft, every edit answers 409.
func TestDraftEdits_RefusedWhileAPublishRuns(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := coursesvc.NewService(env.DB)
	owner := coursesvc.Caller{UserID: uuid.New()}
	c, l := coursetest.Course(t, env.DB, owner.UserID, "Locked")
	require.NoError(t, env.DB.Exec(`UPDATE course_versions SET workflow_id = 'publish-x', publish_started_at = now() WHERE course_id = ?`, c.ID).Error)

	_, err := svc.UpdateDraft(ctx, owner, c.ID, coursesvc.DraftMeta{Title: "x", Level: domain.LevelBeginner})
	require.ErrorIs(t, err, domain.ErrPublishRunning)
	_, err = svc.AddModule(ctx, owner, c.ID, "m", 0)
	require.ErrorIs(t, err, domain.ErrPublishRunning)
	_, err = svc.UpdateLesson(ctx, owner, l.ID, coursesvc.LessonChange{Title: strp("x")})
	require.ErrorIs(t, err, domain.ErrPublishRunning)
	require.ErrorIs(t, svc.DeleteLesson(ctx, owner, l.ID), domain.ErrPublishRunning)
}

// A live course gets a new draft by copying live, keeping the keys; live
// content cannot be edited.
func TestCreateDraft_CopiesLiveKeepingKeys(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := coursesvc.NewService(env.DB)
	owner := coursesvc.Caller{UserID: uuid.New()}
	c, l := coursetest.Course(t, env.DB, owner.UserID, "Copy")

	_, err := svc.CreateDraft(ctx, owner, c.ID)
	require.ErrorIs(t, err, domain.ErrNotPublished)
	coursetest.GoLive(t, env.DB, c.ID)
	_, err = svc.UpdateLesson(ctx, owner, l.ID, coursesvc.LessonChange{Title: strp("x")})
	require.ErrorIs(t, err, domain.ErrLessonNotFound, "a live lesson is not editable")
	_, err = svc.UpdateDraft(ctx, owner, c.ID, coursesvc.DraftMeta{Title: "x", Level: domain.LevelBeginner})
	require.ErrorIs(t, err, domain.ErrNoDraft)

	draft, err := svc.CreateDraft(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, domain.SlotDraft, draft.Version.Slot)
	require.Len(t, draft.Modules, 1, "the copied content comes back")
	_, err = svc.CreateDraft(ctx, owner, c.ID)
	require.ErrorIs(t, err, domain.ErrDraftExists)
	view, err := svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Len(t, view.Draft.Modules, 1)
	require.Equal(t, l.LessonKey, view.Draft.Modules[0].Lessons[0].LessonKey)
	require.NotEqual(t, l.ID, view.Draft.Modules[0].Lessons[0].ID)
	require.Equal(t, view.Live.Modules[0].ModuleKey, view.Draft.Modules[0].ModuleKey)
}

func TestPrerequisites(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := coursesvc.NewService(env.DB)
	owner := coursesvc.Caller{UserID: uuid.New()}
	a, _ := coursetest.Course(t, env.DB, owner.UserID, "A")
	b, _ := coursetest.Course(t, env.DB, owner.UserID, "B")
	c, _ := coursetest.Course(t, env.DB, owner.UserID, "C")

	require.ErrorIs(t, svc.AddPrerequisite(ctx, owner, b.ID, a.ID), domain.ErrCourseNotFound, "an unpublished course cannot be a prerequisite")
	for _, id := range []uuid.UUID{a.ID, b.ID, c.ID} {
		coursetest.GoLive(t, env.DB, id)
	}
	require.NoError(t, svc.AddPrerequisite(ctx, owner, b.ID, a.ID)) // A before B
	require.NoError(t, svc.AddPrerequisite(ctx, owner, c.ID, b.ID)) // B before C
	require.ErrorIs(t, svc.AddPrerequisite(ctx, owner, b.ID, a.ID), domain.ErrPrerequisiteExists)
	require.ErrorIs(t, svc.AddPrerequisite(ctx, owner, a.ID, c.ID), domain.ErrPrerequisiteCycle, "C requires A through B")
	require.ErrorIs(t, svc.AddPrerequisite(ctx, owner, a.ID, a.ID), domain.ErrPrerequisiteCycle)

	d, _ := coursetest.Course(t, env.DB, owner.UserID, "D")
	coursetest.GoLive(t, env.DB, d.ID)
	require.NoError(t, env.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, d.ID).Error)
	require.ErrorIs(t, svc.AddPrerequisite(ctx, owner, a.ID, d.ID), domain.ErrPrerequisiteArch)

	stranger := coursesvc.Caller{UserID: uuid.New()}
	require.ErrorIs(t, svc.AddPrerequisite(ctx, stranger, c.ID, d.ID), domain.ErrCourseNotFound)

	view, err := svc.View(ctx, owner, b.ID)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{a.ID}, view.Prerequisites)
	require.NoError(t, svc.RemovePrerequisite(ctx, owner, b.ID, a.ID))
	require.ErrorIs(t, svc.RemovePrerequisite(ctx, owner, b.ID, a.ID), domain.ErrCourseNotFound)

	// RESTRICT: a course that is still a prerequisite cannot be deleted.
	err = env.DB.Exec(`DELETE FROM courses WHERE id = ?`, b.ID).Error
	require.Error(t, err, "B is C's prerequisite")
}

func TestStudents_ActiveOnlyNewestFirstWithNames(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := coursesvc.NewService(env.DB)
	owner := coursesvc.Caller{UserID: uuid.New()}
	c, _ := coursetest.Course(t, env.DB, owner.UserID, "Class")
	coursetest.GoLive(t, env.DB, c.ID)
	ann, bob, gone := uuid.New(), uuid.New(), uuid.New()
	coursetest.Name(t, env.DB, ann, "Ann")
	coursetest.Name(t, env.DB, bob, "Bob")
	coursetest.Enroll(t, env.DB, c.ID, ann)
	coursetest.Enroll(t, env.DB, c.ID, bob)
	wid := coursetest.Enroll(t, env.DB, c.ID, gone)
	require.NoError(t, env.DB.Exec(`UPDATE enrollments SET withdrawn_at = now() WHERE id = ?`, wid).Error)

	page, err := svc.Students(ctx, owner, c.ID, nil, 1)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, "Bob", page[0].FullName, "newest first")
	_, err = svc.Students(ctx, coursesvc.Caller{UserID: uuid.New()}, c.ID, nil, 10)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
	all, err := svc.Students(ctx, owner, c.ID, nil, 10)
	require.NoError(t, err)
	require.Len(t, all, 2, "a withdrawn student is not listed")
}

func TestUploadURL_ChecksBeforeTheStore(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := coursesvc.NewService(env.DB)
	owner := coursesvc.Caller{UserID: uuid.New()}
	c, _ := coursetest.Course(t, env.DB, owner.UserID, "Uploads")
	req := coursesvc.UploadRequest{CourseID: c.ID, FileName: "a.mp4", ContentType: "video/mp4", SizeBytes: 10}
	_, err := svc.CreateUploadURL(ctx, nil, owner, req)
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, 503, ae.HTTPStatus, "no store configured")
	bad := req
	bad.ContentType = "application/x-msdownload"
	_, err = svc.CreateUploadURL(ctx, nil, owner, bad)
	ae, _ = apperrors.As(err)
	require.Equal(t, "unsupported_content_type", ae.Code)
	_, err = svc.CreateUploadURL(ctx, nil, coursesvc.Caller{UserID: uuid.New()}, req)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)

	key := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".mp4"
	require.NoError(t, coursesvc.ValidateAssetKey(key, c.ID))
	require.Error(t, coursesvc.ValidateAssetKey(key, uuid.New()), "another course's key")
	require.Error(t, coursesvc.ValidateAssetKey("courses/../x.mp4", c.ID))
}

func intp(n int) *int                { return &n }
func strp(s string) *string          { return &s }
func rawp(s string) *json.RawMessage { r := json.RawMessage(s); return &r }

// Review fixes (PR 3): same-module moves land where asked; admins cannot edit
// a draft; budgets; content must be an object; a module of someone else's
// course looks missing; concurrent opposite prerequisites cannot both commit.
func TestReviewFixes(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := coursesvc.NewService(env.DB)
	owner := coursesvc.Caller{UserID: uuid.New()}
	c, a := coursetest.Course(t, env.DB, owner.UserID, "Moves")
	b, err := svc.AddLesson(ctx, owner, a.ModuleID, coursesvc.NewLesson{Title: "B", ContentType: domain.ContentText, Position: 1})
	require.NoError(t, err)
	cl, err := svc.AddLesson(ctx, owner, a.ModuleID, coursesvc.NewLesson{Title: "C", ContentType: domain.ContentText, Position: 2})
	require.NoError(t, err)
	order := func() []uuid.UUID {
		var ids []string
		require.NoError(t, env.DB.Raw(`SELECT id::text FROM lessons WHERE module_id = ? ORDER BY position`, a.ModuleID).Scan(&ids).Error)
		out := make([]uuid.UUID, len(ids))
		for i, id := range ids {
			out[i] = uuid.MustParse(id)
		}
		return out
	}
	_, err = svc.UpdateLesson(ctx, owner, a.ID, coursesvc.LessonChange{Position: intp(2)})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{b.ID, cl.ID, a.ID}, order(), "moved to the end")
	_, err = svc.UpdateLesson(ctx, owner, a.ID, coursesvc.LessonChange{Position: intp(1)})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{b.ID, a.ID, cl.ID}, order())
	_, err = svc.UpdateLesson(ctx, owner, b.ID, coursesvc.LessonChange{Position: intp(1)})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{a.ID, b.ID, cl.ID}, order(), "moved down by one")

	admin := coursesvc.Caller{UserID: uuid.New(), Admin: true}
	_, err = svc.AddModule(ctx, admin, c.ID, "x", 0)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
	_, err = svc.Students(ctx, admin, c.ID, nil, 10)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)

	stranger := coursesvc.Caller{UserID: uuid.New()}
	_, err = svc.UpdateModule(ctx, stranger, a.ModuleID, coursesvc.ModuleChange{Title: strp("x")})
	require.ErrorIs(t, err, domain.ErrModuleNotFound, "someone else's module looks missing")
	require.ErrorIs(t, svc.DeleteLesson(ctx, stranger, a.ID), domain.ErrLessonNotFound)

	_, err = svc.UpdateLesson(ctx, owner, a.ID, coursesvc.LessonChange{Content: rawp(`[1,2]`)})
	require.Error(t, err)
	_, err = svc.UpdateLesson(ctx, owner, a.ID, coursesvc.LessonChange{Content: rawp(`null`)})
	require.Error(t, err)

	for i := 1; i < domain.MaxModules; i++ {
		_, err := svc.AddModule(ctx, owner, c.ID, "m", 99)
		require.NoError(t, err)
	}
	_, err = svc.AddModule(ctx, owner, c.ID, "one too many", 0)
	require.ErrorIs(t, err, domain.ErrTooManyModules)
	require.NoError(t, env.DB.Exec(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
		SELECT gen_random_uuid(), ?, version_id, gen_random_uuid(), g + 3, 'filler', 'text' FROM lessons, generate_series(0, ?) g WHERE id = ?`,
		a.ModuleID, domain.MaxLessonsPerModule-4, a.ID).Error)
	_, err = svc.AddLesson(ctx, owner, a.ModuleID, coursesvc.NewLesson{Title: "too many", ContentType: domain.ContentText})
	require.ErrorIs(t, err, domain.ErrTooManyLessons)

	// Opposite prerequisites at once: at most one commits.
	x, _ := coursetest.Course(t, env.DB, owner.UserID, "X")
	y, _ := coursetest.Course(t, env.DB, owner.UserID, "Y")
	coursetest.GoLive(t, env.DB, x.ID)
	coursetest.GoLive(t, env.DB, y.ID)
	errs := make(chan error, 2)
	go func() { errs <- svc.AddPrerequisite(ctx, owner, x.ID, y.ID) }()
	go func() { errs <- svc.AddPrerequisite(ctx, owner, y.ID, x.ID) }()
	e1, e2 := <-errs, <-errs
	require.False(t, e1 == nil && e2 == nil, "both directions committed: a cycle")
	var edges int64
	require.NoError(t, env.DB.Raw(`SELECT count(*) FROM course_prerequisites WHERE course_id IN (?, ?)`, x.ID, y.ID).Scan(&edges).Error)
	require.EqualValues(t, 1, edges)
}
