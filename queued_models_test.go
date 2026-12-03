package laravel_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/laraveltest"
	"go.laravel.com/model"
	"go.laravel.com/queue"
	"go.laravel.com/queuetest"
)

type jobUser struct {
	ID    int64     `json:"id"`
	Name  string    `json:"name"`
	Posts []jobPost `json:"posts,omitzero" model:"has_many,foreign_key=user_id"`
}

func (jobUser) TableName() string { return "apptest_job_users" }

type jobPost struct {
	ID     int64  `json:"id"`
	UserID int64  `json:"user_id"`
	Title  string `json:"title"`
}

func (jobPost) TableName() string { return "apptest_job_posts" }

// greetJob notes the names and titles its models hold when it runs.
type greetJob struct {
	Key    string
	User   jobUser   `queue:"model"`
	Editor *jobUser  `queue:"model"`
	Posts  []jobPost `queue:"model"`
}

func (greetJob) JobOptions() queue.Options {
	return queue.Options{Tries: 3, FailWhenMissingModels: true}
}

func (j greetJob) Handle(ctx context.Context) error {
	editor := "none"
	if j.Editor != nil {
		editor = j.Editor.Name
	}
	var titles []string
	for _, p := range j.Posts {
		titles = append(titles, p.Title)
	}
	note(j.Key, fmt.Sprintf("%s, %d posts loaded, editor %s, %v", j.User.Name, len(j.User.Posts), editor, titles))

	return nil
}

func (j greetJob) Failed(ctx context.Context, err error) error {
	note(j.Key, "failed")
	return nil
}

type forgetJob struct {
	Key  string
	User jobUser `queue:"model"`
}

func (j forgetJob) Handle(ctx context.Context) error {
	note(j.Key, "forgot "+j.User.Name)
	return nil
}

type jobRegion struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

func (jobRegion) TableName() string { return "apptest_job_regions" }

type summarizeJob struct {
	Key    string
	Region jobRegion `queue:"model,connection=reporting"`
}

func (j summarizeJob) Handle(ctx context.Context) error {
	note(j.Key, "summarized "+j.Region.Name)
	return nil
}

// reportedRegion is a region that names the reporting connection itself.
type reportedRegion jobRegion

func (reportedRegion) TableName() string { return "apptest_job_regions" }

func (reportedRegion) Connection(ctx context.Context) (*db.DB, error) {
	return db.From(db.Connection(ctx, "reporting")), nil
}

type reportJob struct {
	Key    string
	Region reportedRegion `queue:"model"`
}

func (j reportJob) Handle(ctx context.Context) error {
	note(j.Key, "reported "+j.Region.Name)
	return nil
}

// regionalJob notes the name of a region that lives on another database
// and whose field names no connection.
type regionalJob struct {
	Key     string
	Region  jobRegion   `queue:"model"`
	Regions []jobRegion `queue:"model"`
}

func (j regionalJob) Handle(ctx context.Context) error {
	note(j.Key, "regional "+j.Region.Name)
	return nil
}

// districtKey is the context key of the connection a district lives on,
// which a request sets and a worker doesn't.
type districtKey struct{}

// district is a region that chooses its connection from the context.
type district jobRegion

func (district) TableName() string { return "apptest_job_regions" }

func (district) Connection(ctx context.Context) (*db.DB, error) {
	name, ok := ctx.Value(districtKey{}).(string)
	if !ok {
		return nil, errors.New("the context names no district's connection")
	}

	return db.From(db.Connection(ctx, name)), nil
}

type districtJob struct {
	Key       string
	District  district   `queue:"model"`
	Districts []district `queue:"model"`
}

func (j districtJob) Handle(ctx context.Context) error {
	note(j.Key, "district "+j.District.Name)
	return nil
}

// borough is a region whose Home names the connection it lives on.
type borough struct {
	ID   int64
	Home string `db:"-"`
}

func (borough) TableName() string { return "apptest_job_regions" }

func (b borough) Connection(ctx context.Context) (*db.DB, error) {
	if b.Home == "" {
		return nil, nil
	}

	return db.From(db.Connection(ctx, b.Home)), nil
}

type boroughsJob struct {
	Boroughs []borough `queue:"model"`
}

func (boroughsJob) Handle(ctx context.Context) error { return nil }

// welcomeCallback notes the user's name when its batch finishes.
type welcomeCallback struct {
	Key  string
	User jobUser `queue:"model"`
}

func (c welcomeCallback) Then(ctx context.Context, batch *queue.Batch) error {
	note(c.Key, "welcome "+c.User.Name)
	return nil
}

// strictWelcomeCallback is a welcomeCallback that fails when its user is
// gone.
type strictWelcomeCallback welcomeCallback

func (strictWelcomeCallback) JobOptions() queue.Options {
	return queue.Options{FailWhenMissingModels: true}
}

func (c strictWelcomeCallback) Then(ctx context.Context, batch *queue.Batch) error {
	note(c.Key, "strict welcome "+c.User.Name)
	return nil
}

var modelJobs = []any{greetJob{}, forgetJob{}, noteJob{}, batchNotes{}, welcomeCallback{}, strictWelcomeCallback{}}

func createJobModelTables(t *testing.T, conn *db.DB) {
	t.Helper()
	schema := conn.Schema()
	for _, table := range []string{"apptest_job_posts", "apptest_job_users"} {
		if err := schema.DropIfExists(t.Context(), table); err != nil {
			t.Fatal(err)
		}
	}
	if err := schema.Create(t.Context(), "apptest_job_users", func(table *db.Blueprint) {
		table.ID()
		table.String("name")
	}); err != nil {
		t.Fatal(err)
	}
	if err := schema.Create(t.Context(), "apptest_job_posts", func(table *db.Blueprint) {
		table.ID()
		table.BigInteger("user_id")
		table.String("title")
	}); err != nil {
		t.Fatal(err)
	}
}

// modelsClient is an application whose default queue connection keeps its
// jobs in conn's database, with the job models' tables there.
func modelsClient(t *testing.T, cfg *config.Config, conn *db.DB, jobs ...any) *laraveltest.Client {
	t.Helper()
	client, _ := loggedModelsClient(t, cfg, conn, jobs...)

	return client
}

// loggedModelsClient is a modelsClient that also returns what it logs. It
// notes each processed job's outcome under processedKey(t).
func loggedModelsClient(t *testing.T, cfg *config.Config, conn *db.DB, jobs ...any) (*laraveltest.Client, *lockedBuffer) {
	t.Helper()
	useQueueTables(t, cfg, conn)
	createJobModelTables(t, conn)
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	processed := laravel.Listen(func(_ context.Context, e queue.JobProcessed) error {
		note(processedKey(t), fmt.Sprintf("%s %s", jobLabelOf(e.Job.Name), e.Outcome))
		return nil
	})

	return laraveltest.New(t, laravel.Options{Config: cfg, Jobs: append(jobs, modelJobs...), Drivers: databaseDrivers, Logger: logger, Listeners: []laravel.Listener{processed}}), logs
}

// processedKey is the key loggedModelsClient notes outcomes under.
func processedKey(t *testing.T) string { return t.Name() + "/processed" }

// jobLabelOf is a job's name without its package path.
func jobLabelOf(name string) string { return name[strings.LastIndex(name, ".")+1:] }

func create[T any](t *testing.T, conn *db.DB, m T) T {
	t.Helper()
	if err := model.Create(conn.Context(t.Context()), &m); err != nil {
		t.Fatal(err)
	}

	return m
}

func TestModelFieldsAreStoredAsKeysAndReadAgainBeforeTheJobRuns(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		client, key := modelsClient(t, cfg, conn), noteKey(t)
		ctx := client.Context()
		ada, grace := create(t, conn, jobUser{Name: "Ada"}), create(t, conn, jobUser{Name: "Grace"})
		first := create(t, conn, jobPost{UserID: ada.ID, Title: "First"})
		second := create(t, conn, jobPost{UserID: ada.ID, Title: "Second"})
		third := create(t, conn, jobPost{UserID: ada.ID, Title: "Third"})
		ada.Posts = []jobPost{first}

		_, err := queue.Bulk(ctx,
			greetJob{Key: key, User: ada, Editor: &grace, Posts: []jobPost{third, first, second}},
			greetJob{Key: key, User: grace},
		)
		if err != nil {
			t.Fatal(err)
		}
		payloads, err := db.Table("apptest_jobs").On(conn).OrderBy("id").Pluck[string](ctx, "payload")
		if err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf(`"data":{"Key":%q,"User":%d,"Editor":%d,"Posts":[%d,%d,%d]}`, key, ada.ID, grace.ID, third.ID, first.ID, second.ID)
		if !strings.Contains(payloads[0], want) {
			t.Errorf("the queue stored %s, want the models' IDs, as in %s", payloads[0], want)
		}
		if want := fmt.Sprintf(`"User":%d,"Editor":null,"Posts":[]`, grace.ID); !strings.Contains(payloads[1], want) {
			t.Errorf("the queue stored %s, want %s", payloads[1], want)
		}

		if _, err := db.Table("apptest_job_users").On(conn).Where("id", "=", ada.ID).Update(ctx, db.Values{"name": "Ada Lovelace"}); err != nil {
			t.Fatal(err)
		}
		if err := model.Delete(ctx, &second); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		if got := noted(key); !slices.Equal(got, []string{
			"Ada Lovelace, 0 posts loaded, editor Grace, [Third First]",
			"Grace, 0 posts loaded, editor none, []",
		}) {
			t.Errorf("the jobs noted %q, want the rows as they were when the jobs ran, in the stored order, without the deleted post", got)
		}
		client.AssertDatabaseCount("apptest_jobs", 0)
	})
}

func TestFailWhenMissingModelsFailsTheJobForGoodWithoutItsFailedMethod(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		client, key := modelsClient(t, cfg, conn), noteKey(t)
		ctx := client.Context()
		ada, grace := create(t, conn, jobUser{Name: "Ada"}), create(t, conn, jobUser{Name: "Grace"})
		id, err := queue.Dispatch(ctx, greetJob{Key: key, User: ada, Editor: &grace})
		if err != nil {
			t.Fatal(err)
		}
		if err := model.Delete(ctx, &grace); err != nil {
			t.Fatal(err)
		}

		result := client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if strings.Contains(result.Stderr, "retrying") {
			t.Errorf("the worker retried the job, though its row is gone:\n%s", result.Stderr)
		}
		if got := noted(key); len(got) != 0 {
			t.Errorf("the job noted %q, want neither Handle nor Failed to run", got)
		}
		client.AssertDatabaseCount("apptest_jobs", 0)
		client.AssertDatabaseHas("apptest_failed_jobs", db.Values{
			"job_id": string(id),
			"error":  fmt.Sprintf("queue: the job go.laravel.com_test.greetJob can't run, because no laravel_test.jobUser has the ID %d any more", grace.ID),
		})
	})
}

func TestAJobWhoseModelIsGoneIsDeletedAndEndsItsChain(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		client, logs := loggedModelsClient(t, cfg, conn)
		key := noteKey(t)
		ctx := client.Context()
		ada := create(t, conn, jobUser{Name: "Ada"})
		if _, err := queue.NewChain(forgetJob{Key: key, User: ada}, noteJob{Key: key, Note: "next"}).Dispatch(ctx); err != nil {
			t.Fatal(err)
		}
		if err := model.Delete(ctx, &ada); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); len(got) != 0 {
			t.Errorf("noted %q, want the job deleted without running, and its chain ended", got)
		}
		if want := fmt.Sprintf("level=INFO msg=\"deleted a queued job whose models are gone\" error=\"queue: the job go.laravel.com_test.forgetJob can't run, because no laravel_test.jobUser has the ID %d any more\"", ada.ID); !strings.Contains(logs.String(), want) {
			t.Errorf("the worker logged\n%s\nwant it to log the deleted job, as in %s", logs, want)
		}
		client.AssertDatabaseCount("apptest_jobs", 0).AssertDatabaseCount("apptest_failed_jobs", 0)
		if got := noted(processedKey(t)); !slices.Equal(got, []string{"forgetJob missing models"}) {
			t.Errorf("JobProcessed reported %q, want the job's outcome to be missing models", got)
		}

		key = noteKey(t) + "/batch"
		grace := create(t, conn, jobUser{Name: "Grace"})
		_, err := queue.NewBatch(forgetJob{Key: key, User: grace}, noteJob{Key: key, Note: "b"}).
			Then(batchNotes{Key: key}).Catch(batchNotes{Key: key}).Finally(batchNotes{Key: key}).Dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := model.Delete(ctx, &grace); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); len(got) != 3 || got[0] != "b" || !strings.HasPrefix(got[1], "then ") || got[2] != "finally cancelled=false" {
			t.Errorf("noted %q, want the batch to skip the deleted job and finish", got)
		}
	})
}

func TestACallbackWhoseModelIsGoneIsSkippedUnlessItAsksToFail(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		client, logs := loggedModelsClient(t, cfg, conn)
		key := noteKey(t)
		ctx := client.Context()
		ada, grace := create(t, conn, jobUser{Name: "Ada"}), create(t, conn, jobUser{Name: "Grace"})
		_, err := queue.NewBatch(noteJob{Key: key, Note: "job"}).
			Then(welcomeCallback{Key: key, User: grace}, strictWelcomeCallback{Key: key, User: grace}, welcomeCallback{Key: key, User: ada}).
			Dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := model.Delete(ctx, &grace); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); !slices.Equal(got, []string{"job", "welcome Ada"}) {
			t.Errorf("noted %q, want the callbacks whose user is gone skipped", got)
		}
		missing := fmt.Sprintf("Callback can't run, because no laravel_test.jobUser has the ID %d any more", grace.ID)
		skipped := `level=INFO msg="skipped a batch callback whose models are gone" callback=go.laravel.com_test.welcomeCallback error="queue: the job go.laravel.com_test.welcome` + missing
		failed := `level=ERROR msg="queue: the job go.laravel.com_test.strictWelcome` + missing
		if got := logs.String(); !strings.Contains(got, skipped) || !strings.Contains(got, failed) {
			t.Errorf("the worker logged\n%s\nwant\n%s\nand\n%s", got, skipped, failed)
		}
	})
}

func TestAModelFieldReadsFromTheConnectionItsTagNames(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		reportingURL := "sqlite://" + filepath.Join(t.TempDir(), "reporting.sqlite")
		reporting, err := db.Open(db.Config{URL: reportingURL}, databaseDrivers...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reporting.Close() })
		if err := reporting.Schema().Create(t.Context(), "apptest_job_regions", func(table *db.Blueprint) {
			table.ID()
			table.String("name")
		}); err != nil {
			t.Fatal(err)
		}
		north := create(t, reporting, jobRegion{Name: "North"})
		cfg.Database.Connections = map[string]config.Connection{"reporting": {URL: reportingURL}}
		client, key := modelsClient(t, cfg, conn, summarizeJob{}), noteKey(t)

		if _, err := queue.Dispatch(client.Context(), summarizeJob{Key: key, Region: north}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Table("apptest_job_regions").On(reporting).Where("id", "=", north.ID).Update(t.Context(), db.Values{"name": "North East"}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		if got := noted(key); !slices.Equal(got, []string{"summarized North East"}) {
			t.Errorf("noted %q, want the region read again from the reporting connection", got)
		}
	})
}

func TestAModelFieldReadsFromTheConnectionItsModelChooses(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		reportingURL := "sqlite://" + filepath.Join(t.TempDir(), "reporting.sqlite")
		reporting, err := db.Open(db.Config{URL: reportingURL}, databaseDrivers...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reporting.Close() })
		if err := reporting.Schema().Create(t.Context(), "apptest_job_regions", func(table *db.Blueprint) {
			table.ID()
			table.String("name")
		}); err != nil {
			t.Fatal(err)
		}
		cfg.Database.Connections = map[string]config.Connection{"reporting": {URL: reportingURL}}
		client, key := modelsClient(t, cfg, conn, reportJob{}), noteKey(t)
		north := reportedRegion{Name: "North"}
		if err := model.Create(client.Context(), &north); err != nil {
			t.Fatal(err)
		}

		if _, err := queue.Dispatch(client.Context(), reportJob{Key: key, Region: north}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Table("apptest_job_regions").On(reporting).Where("id", "=", north.ID).Update(t.Context(), db.Values{"name": "North East"}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		if got := noted(key); !slices.Equal(got, []string{"reported North East"}) {
			t.Errorf("noted %q, want the region read again from the connection its model chooses", got)
		}
	})
}

// reportingRegions opens the reporting database with the regions table on
// it, and names it in cfg.
func reportingRegions(t *testing.T, cfg *config.Config) *db.DB {
	t.Helper()
	reportingURL := "sqlite://" + filepath.Join(t.TempDir(), "reporting.sqlite")
	reporting, err := db.Open(db.Config{URL: reportingURL}, databaseDrivers...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reporting.Close() })
	if err := reporting.Schema().Create(t.Context(), "apptest_job_regions", func(table *db.Blueprint) {
		table.ID()
		table.String("name")
	}); err != nil {
		t.Fatal(err)
	}
	cfg.Database.Connections = map[string]config.Connection{"reporting": {URL: reportingURL}}

	return reporting
}

func TestAModelFieldIsReadFromTheConnectionItWasDispatchedOn(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		reporting := reportingRegions(t, cfg)
		north, south := create(t, reporting, jobRegion{Name: "North"}), create(t, reporting, jobRegion{Name: "South"})
		client, key := modelsClient(t, cfg, conn, regionalJob{}), noteKey(t)

		ctx := db.Connection(client.Context(), "reporting")
		if _, err := queue.Dispatch(ctx, regionalJob{Key: key, Region: north, Regions: []jobRegion{north, south}}); err != nil {
			t.Fatal(err)
		}
		payloads, err := db.Table("apptest_jobs").On(conn).Pluck[string](client.Context(), "payload")
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{`"databases":{"`, `"Region":"reporting"`, `"Regions":"reporting"`} {
			if len(payloads) != 1 || !strings.Contains(payloads[0], want) {
				t.Errorf("the queue stored %q, want the connection the models were dispatched on, as in %s", payloads, want)
			}
		}
		if _, err := db.Table("apptest_job_regions").On(reporting).Where("id", "=", north.ID).Update(t.Context(), db.Values{"name": "North East"}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		if got := noted(key); !slices.Equal(got, []string{"regional North East"}) {
			t.Errorf("noted %q, want the region read again from the connection it was dispatched on", got)
		}

		key = noteKey(t) + "/chain"
		if _, err := queue.NewChain(noteJob{Key: key, Note: "first"}, regionalJob{Key: key, Region: south}).Dispatch(ctx); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); !slices.Equal(got, []string{"first", "regional South"}) {
			t.Errorf("noted %q, want the chain's second job to read its region from the connection the chain was dispatched on", got)
		}
	})
}

func TestAModelFieldIsReadFromTheConnectionItsModelChoseAtDispatch(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		reporting := reportingRegions(t, cfg)
		client, key := modelsClient(t, cfg, conn, districtJob{}), noteKey(t)
		ctx := context.WithValue(client.Context(), districtKey{}, "reporting")
		east := district{Name: "East"}
		if err := model.Create(ctx, &east); err != nil {
			t.Fatal(err)
		}

		if _, err := queue.Dispatch(ctx, districtJob{Key: key, District: east}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Table("apptest_job_regions").On(reporting).Where("id", "=", east.ID).Update(t.Context(), db.Values{"name": "Far East"}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		if got := noted(key); !slices.Equal(got, []string{"district Far East"}) {
			t.Errorf("noted %q, want the district read again from the connection it chose when the job was dispatched", got)
		}
	})
}

func TestAModelFieldWhoseModelsChooseDifferentConnectionsFailsTheDispatch(t *testing.T) {
	cfg := laraveltest.Config()
	cfg.Database.URL = "sqlite://" + filepath.Join(t.TempDir(), "database.sqlite")
	reportingRegions(t, cfg)
	client := laraveltest.New(t, laravel.Options{Config: cfg, Jobs: []any{boroughsJob{}}, Drivers: databaseDrivers})

	_, err := queue.Dispatch(client.Context(), boroughsJob{Boroughs: []borough{{ID: 1, Home: "reporting"}, {ID: 2}}})
	if want := "queue: the job go.laravel.com_test.boroughsJob's Boroughs field holds models on different database connections"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("Dispatch returned %v, want %s", err, want)
	}
}

func TestDispatchSyncInATransactionReadsItsModelsThroughIt(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		createJobModelTables(t, conn)
		client, key := laraveltest.New(t, laravel.Options{Config: cfg, Jobs: modelJobs, Drivers: databaseDrivers}), noteKey(t)

		err := db.Transaction(client.Context(), func(ctx context.Context) error {
			ada := jobUser{Name: "Ada"}
			if err := model.Create(ctx, &ada); err != nil {
				return err
			}

			return queue.DispatchSync(ctx, greetJob{Key: key, User: ada})
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := noted(key); !slices.Equal(got, []string{"Ada, 0 posts loaded, editor none, []"}) {
			t.Errorf("noted %q, want the job to find the row the transaction created", got)
		}
	})
}

func TestTheFakeReadsModelsBackWithoutTheirRelationships(t *testing.T) {
	options := laravel.Options{Config: laraveltest.Config(), Jobs: modelJobs}
	client := laraveltest.New(t, options)
	fake := queuetest.New(client)
	q := queue.From(client.Context())

	ada := jobUser{ID: 7, Name: "Ada", Posts: []jobPost{{ID: 1, Title: "First"}}}
	if _, err := q.Dispatch(t.Context(), greetJob{User: ada, Editor: &ada, Posts: ada.Posts}); err != nil {
		t.Fatal(err)
	}

	pushed := fake.Pushed[greetJob]()
	if len(pushed) != 1 {
		t.Fatalf("the fake recorded %d jobs, want 1", len(pushed))
	}
	job := pushed[0].Job
	if job.User.Name != "Ada" || job.User.Posts != nil || job.Editor == nil || job.Editor.Posts != nil || len(job.Posts) != 1 || job.Posts[0].Title != "First" {
		t.Errorf("the fake read back %+v, want the models without their posts", job)
	}
	if len(ada.Posts) != 1 {
		t.Errorf("reading the job back changed the dispatched user's posts to %v", ada.Posts)
	}
}

type badModelTag struct {
	User jobUser `queue:"models"`
}

func (badModelTag) Handle(ctx context.Context) error { return nil }

type notAModel struct {
	Name string `queue:"model"`
}

func (notAModel) Handle(ctx context.Context) error { return nil }

type unknownConnection struct {
	User jobUser `queue:"model,connection=archive"`
}

func (unknownConnection) Handle(ctx context.Context) error { return nil }

func TestJobModelMistakesStopTheApplication(t *testing.T) {
	_, err := laravel.New(laravel.Options{Config: laraveltest.Config(), Jobs: []any{badModelTag{}, notAModel{}, unknownConnection{}}})
	for _, want := range []string{
		`the field laravel_test.badModelTag.User has the tag queue:"models"`,
		`the field laravel_test.notAModel.Name is tagged queue:"model", so it holds a model, a pointer to one, or a slice of them: model: a model is a struct with an ID field, but string is a string`,
		`reads its User field from the database connection "archive", which isn't in config.Database.Connections`,
	} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("New returned %v, want an error containing %q", err, want)
		}
	}
}

func TestAJobCantHoldAModelWithoutAnID(t *testing.T) {
	q := queue.From(laraveltest.New(t, laravel.Options{Config: laraveltest.Config(), Jobs: modelJobs}).Context())

	_, err := q.Dispatch(t.Context(), greetJob{User: jobUser{Name: "Ada"}})
	if want := "greetJob's User field holds a laravel_test.jobUser with no ID: create it before you dispatch the job"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("Dispatch returned %v, want an error containing %q", err, want)
	}
}
