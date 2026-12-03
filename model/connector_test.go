package model_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.laravel.com/db"
	"go.laravel.com/db/mysql"
	"go.laravel.com/db/postgres"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/model"
	"go.laravel.com/pagination"
)

// A Customer lives on the customers database, whichever connection the
// context carries, and its notes and grants live there with it.
type Customer struct {
	ID        int64
	Name      string
	Visits    int64
	CreatedAt time.Time
	UpdatedAt time.Time
	// Hooked is where the Creating hook ran.
	Hooked string `db:"-"`

	Notes      []CustomerNote `model:"has_many"`
	NotesCount *int           `model:"count"`
	Grants     []Grant        `model:"belongs_to_many,table=connectortest_customer_grant"`
}

func (Customer) TableName() string { return "connectortest_customers" }

// customersKey is the context key of the customers database.
type customersKey struct{}

var errNoCustomers = errors.New("the context carries no customers database")

func (Customer) Connection(ctx context.Context) (*db.DB, error) {
	customers, _ := ctx.Value(customersKey{}).(*db.DB)
	if customers == nil {
		return nil, errNoCustomers
	}

	return customers, nil
}

func (c *Customer) Creating(ctx context.Context) error {
	c.Hooked = "elsewhere"
	if db.InTransaction(ctx) && db.From(ctx).Pool() == ctx.Value(customersKey{}).(*db.DB).Pool() {
		c.Hooked = "in a transaction on the customers database"
	}

	return nil
}

type CustomerNote struct {
	ID         int64
	CustomerID int64
	Body       string
}

func (CustomerNote) TableName() string { return "connectortest_customer_notes" }

type Grant struct {
	ID   int64
	Name string
}

func (Grant) TableName() string { return "connectortest_grants" }

// A SupportCase lives on the context's connection and belongs to a
// customer.
type SupportCase struct {
	ID         int64
	CustomerID int64
	Subject    string

	Customer *Customer `model:"belongs_to"`
}

func (SupportCase) TableName() string { return "connectortest_support_cases" }

// A Shipment lives on the database of its region.
type Shipment struct {
	ID     int64
	Region string
	Total  int64
}

func (Shipment) TableName() string { return "connectortest_shipments" }

// regionsKey is the context key of the regions' databases.
type regionsKey struct{}

// Connection chooses the shipment's region's database. A query has no region,
// so it runs on the context's connection.
func (o Shipment) Connection(ctx context.Context) (*db.DB, error) {
	if o.Region == "" {
		return nil, nil
	}
	conn, ok := ctx.Value(regionsKey{}).(map[string]*db.DB)[o.Region]
	if !ok {
		return nil, fmt.Errorf("no database for the region %q", o.Region)
	}

	return conn, nil
}

// connected runs test with the support cases on each database the tests can
// reach, and the customers and the shipments of two regions, eu and us, on
// SQLite databases of their own. The context carries them all, and is bound
// to the support cases' database.
func connected(t *testing.T, test func(t *testing.T, ctx context.Context, main, customers *db.DB, regions map[string]*db.DB)) {
	t.Helper()

	mysqlURL := os.Getenv("LARAVEL_TEST_MYSQL_URL")
	for _, u := range []struct{ name, url string }{
		{"sqlite", "sqlite::memory:"},
		{"postgres", os.Getenv("LARAVEL_TEST_POSTGRES_URL")},
		{"mysql", mysqlURL},
		{"mariadb", strings.Replace(mysqlURL, "mysql://", "mariadb://", 1)},
	} {
		t.Run(u.name, func(t *testing.T) {
			if u.url == "" {
				t.Skip("no database URL is set")
			}
			main := open(t, u.url)
			table(t, main, "connectortest_support_cases", func(table *db.Blueprint) {
				table.ID()
				table.BigInteger("customer_id")
				table.String("subject")
			})

			customers := open(t, "sqlite::memory:")
			table(t, customers, "connectortest_customers", func(table *db.Blueprint) {
				table.ID()
				table.String("name")
				table.BigInteger("visits").Default(0)
				table.Timestamps()
			})
			table(t, customers, "connectortest_customer_notes", func(table *db.Blueprint) {
				table.ID()
				table.BigInteger("customer_id")
				table.String("body")
			})
			table(t, customers, "connectortest_grants", func(table *db.Blueprint) {
				table.ID()
				table.String("name")
			})
			table(t, customers, "connectortest_customer_grant", func(table *db.Blueprint) {
				table.BigInteger("customer_id")
				table.BigInteger("grant_id")
			})

			regions := map[string]*db.DB{}
			for _, region := range []string{"eu", "us"} {
				regions[region] = open(t, "sqlite::memory:")
				table(t, regions[region], "connectortest_shipments", func(table *db.Blueprint) {
					table.ID()
					table.String("region")
					table.BigInteger("total").Default(0)
				})
			}

			ctx := context.WithValue(main.Context(t.Context()), customersKey{}, customers)
			test(t, context.WithValue(ctx, regionsKey{}, regions), main, customers, regions)
		})
	}
}

func open(t *testing.T, url string) *db.DB {
	t.Helper()
	conn, err := db.Open(db.Config{URL: url}, postgres.Driver, mysql.Driver, sqlite.Driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

func table(t *testing.T, conn *db.DB, name string, define func(table *db.Blueprint)) {
	t.Helper()
	schema := conn.Schema()
	if err := schema.DropIfExists(t.Context(), name); err != nil {
		t.Fatal(err)
	}
	if err := schema.Create(t.Context(), name, define); err != nil {
		t.Fatal(err)
	}
}

// rows returns the number of rows the table has on conn.
func rows(t *testing.T, conn *db.DB, name string) int {
	t.Helper()
	n, err := db.Table(name).On(conn).Count(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	return n
}

func TestAConnectorChoosesTheConnectionOfAModelsQueriesAndWrites(t *testing.T) {
	connected(t, func(t *testing.T, ctx context.Context, main, customers *db.DB, _ map[string]*db.DB) {
		ada := Customer{Name: "Ada"}
		if err := model.Create(ctx, &ada); err != nil {
			t.Fatal(err)
		}
		if got := rows(t, customers, "connectortest_customers"); got != 1 {
			t.Errorf("the customers database has %d customers, want the one Create wrote", got)
		}
		if ada.Hooked != "in a transaction on the customers database" {
			t.Errorf("the Creating hook ran %s, want in a transaction on the customers database", ada.Hooked)
		}
		supportCase := SupportCase{CustomerID: ada.ID, Subject: "Help"}
		if err := model.Create(ctx, &supportCase); err != nil {
			t.Fatal(err)
		}
		if got := rows(t, main, "connectortest_support_cases"); got != 1 {
			t.Errorf("the context's database has %d supportCases, want the one Create wrote", got)
		}

		if err := model.Update(ctx, &ada, db.Values{"name": "Ada Lovelace"}); err != nil {
			t.Fatal(err)
		}
		if err := model.Increment(ctx, &ada, "visits", 2); err != nil {
			t.Fatal(err)
		}
		if _, err := model.Query[Customer]().WhereEq("id", ada.ID).Increment(ctx, "visits", 3); err != nil {
			t.Fatal(err)
		}
		found, err := model.Find[Customer](ctx, ada.ID)
		if err != nil {
			t.Fatal(err)
		}
		if found.Name != "Ada Lovelace" || found.Visits != 5 {
			t.Errorf("Find read %s with %d visits, want Ada Lovelace with 5", found.Name, found.Visits)
		}
		if err := model.Save(ctx, &found); err != nil {
			t.Fatal(err)
		}
		if err := model.Refresh(ctx, &ada); err != nil || ada.Visits != 5 {
			t.Errorf("Refresh read %d visits, %v, want 5", ada.Visits, err)
		}

		if n, err := model.Query[Customer]().Count(ctx); err != nil || n != 1 {
			t.Errorf("Count returned %d, %v, want 1", n, err)
		}
		if names, err := model.Query[Customer]().Pluck[string](ctx, "name"); err != nil || !slices.Equal(names, []string{"Ada Lovelace"}) {
			t.Errorf("Pluck returned %q, %v, want [Ada Lovelace]", names, err)
		}
		page, err := model.Query[Customer]().SimplePaginate(ctx, pagination.Page{Number: 1, Size: 10})
		if err != nil || len(page.Items()) != 1 {
			t.Errorf("SimplePaginate read %d customers, %v, want 1", len(page.Items()), err)
		}
		for chunk, err := range model.Query[Customer]().ChunkByID(ctx, 10) {
			if err != nil || len(chunk) != 1 {
				t.Errorf("ChunkByID read %d customers, %v, want 1", len(chunk), err)
			}
		}
		for customer, err := range model.Query[Customer]().Cursor(ctx) {
			if err != nil || customer.ID != ada.ID {
				t.Errorf("Cursor read customer %d, %v, want %d", customer.ID, err, ada.ID)
			}
		}

		if err := model.Delete(ctx, &ada); err != nil {
			t.Fatal(err)
		}
		if got := rows(t, customers, "connectortest_customers"); got != 0 {
			t.Errorf("the customers database has %d customers after Delete, want 0", got)
		}
	})
}

func TestOnRunsTheQueryOnItsConnectionWhateverTheConnectorChooses(t *testing.T) {
	connected(t, func(t *testing.T, ctx context.Context, main, customers *db.DB, _ map[string]*db.DB) {
		table(t, main, "connectortest_customers", func(table *db.Blueprint) {
			table.ID()
			table.String("name")
			table.BigInteger("visits").Default(0)
			table.Timestamps()
		})
		if err := model.Create(main.Context(ctx), &Customer{Name: "Copied"}); err != nil {
			t.Fatal(err)
		}
		if got := rows(t, main, "connectortest_customers"); got != 0 {
			t.Errorf("Create wrote %d customers to the context's database, want the customers database to have it", got)
		}
		if err := db.Table("connectortest_customers").On(main).Insert(ctx, db.Values{"name": "Copied"}); err != nil {
			t.Fatal(err)
		}

		if err := model.Create(ctx, &Customer{Name: "Ada"}); err != nil {
			t.Fatal(err)
		}
		names, err := model.Query[Customer]().On(main).OrderBy("name").Pluck[string](ctx, "name")
		if err != nil || !slices.Equal(names, []string{"Copied"}) {
			t.Errorf("a query On the context's database read %q, %v, want [Copied]", names, err)
		}
	})
}

func TestAModelChoosesItsConnectionByItsOwnColumns(t *testing.T) {
	connected(t, func(t *testing.T, ctx context.Context, _, _ *db.DB, regions map[string]*db.DB) {
		paris, boston := Shipment{Region: "eu", Total: 10}, Shipment{Region: "us", Total: 20}
		for _, shipment := range []*Shipment{&paris, &boston} {
			if err := model.Create(ctx, shipment); err != nil {
				t.Fatal(err)
			}
		}
		if err := model.Update(ctx, &paris, db.Values{"total": 15}); err != nil {
			t.Fatal(err)
		}
		eu := regions["eu"].Context(ctx)
		totals, err := model.Query[Shipment]().Pluck[int64](eu, "total")
		if err != nil || !slices.Equal(totals, []int64{15}) {
			t.Errorf("the eu database holds the totals %v, %v, want only the eu shipment's [15]", totals, err)
		}
		if got := rows(t, regions["us"], "connectortest_shipments"); got != 1 {
			t.Errorf("the us database has %d shipments, want 1", got)
		}

		err = model.CreateMany(ctx, []Shipment{{Region: "eu"}, {Region: "us"}})
		if err == nil || !strings.Contains(err.Error(), "index 1 chooses another connection") {
			t.Errorf("CreateMany of two regions' shipments returned %v, want an error naming the shipment at index 1", err)
		}
		if err := model.CreateMany(ctx, []Shipment{{Region: "eu"}, {Region: "eu"}}); err != nil {
			t.Fatal(err)
		}
		if got := rows(t, regions["eu"], "connectortest_shipments"); got != 3 {
			t.Errorf("the eu database has %d shipments, want 3", got)
		}

		if err := model.Create(ctx, &Shipment{Region: "mars"}); err == nil || err.Error() != `no database for the region "mars"` {
			t.Errorf("Create of a shipment to an unknown region returned %v, want the Connection method's error", err)
		}
	})
}

func TestRelationshipsRunOnTheRelatedModelsConnection(t *testing.T) {
	connected(t, func(t *testing.T, ctx context.Context, main, customers *db.DB, _ map[string]*db.DB) {
		ada := Customer{Name: "Ada"}
		if err := model.Create(ctx, &ada); err != nil {
			t.Fatal(err)
		}
		if err := model.CreateRelated(ctx, &ada, "notes", &CustomerNote{Body: "Prefers email"}); err != nil {
			t.Fatal(err)
		}
		admin := Grant{Name: "admin"}
		if err := model.CreateRelated(ctx, &ada, "grants", &admin); err != nil {
			t.Fatal(err)
		}
		editor := Grant{Name: "editor"}
		if err := model.Create(customers.Context(ctx), &editor); err != nil {
			t.Fatal(err)
		}
		if err := model.Attach(ctx, &ada, "grants", editor.ID); err != nil {
			t.Fatal(err)
		}
		if got := rows(t, customers, "connectortest_customer_grant"); got != 2 {
			t.Errorf("the customers database has %d of the customer's join rows, want 2", got)
		}
		supportCase := SupportCase{CustomerID: ada.ID, Subject: "Help"}
		if err := model.Create(ctx, &supportCase); err != nil {
			t.Fatal(err)
		}

		supportCases, err := model.Query[SupportCase]().With("customer.notes").Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(supportCases) != 1 || supportCases[0].Customer == nil || supportCases[0].Customer.Name != "Ada" || len(supportCases[0].Customer.Notes) != 1 {
			t.Errorf("the support cases loaded %+v, want the case with its customer and the customer's note", supportCases)
		}
		if err := model.Load(ctx, &supportCase, "customer"); err != nil || supportCase.Customer == nil {
			t.Errorf("Load loaded %v, %v, want the support case's customer", supportCase.Customer, err)
		}

		loaded, err := model.Query[Customer]().With("notes", "grants").WithCount("notes").First(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(loaded.Notes) != 1 || len(loaded.Grants) != 2 || loaded.NotesCount == nil || *loaded.NotesCount != 1 {
			t.Errorf("the customer loaded %d notes, %d grants, and a count of %v, want 1, 2, and 1", len(loaded.Notes), len(loaded.Grants), loaded.NotesCount)
		}
		notes, err := model.Related[CustomerNote](&ada, "notes").Get(ctx)
		if err != nil || len(notes) != 1 {
			t.Errorf("Related read %d notes, %v, want 1", len(notes), err)
		}
		changes, err := model.Sync(ctx, &ada, "grants", []int64{admin.ID})
		if err != nil || !slices.Equal(changes.Detached, []int64{editor.ID}) {
			t.Errorf("Sync detached %v, %v, want [%d]", changes.Detached, err, editor.ID)
		}
	})
}

func TestAConnectorJoinsTheTransactionOnItsConnectionOnly(t *testing.T) {
	connected(t, func(t *testing.T, ctx context.Context, main, customers *db.DB, _ map[string]*db.DB) {
		errUndo := errors.New("undo")
		err := db.Transaction(customers.Context(ctx), func(ctx context.Context) error {
			if err := model.Create(ctx, &Customer{Name: "Undone"}); err != nil {
				return err
			}

			return errUndo
		})
		if !errors.Is(err, errUndo) {
			t.Fatal(err)
		}
		if got := rows(t, customers, "connectortest_customers"); got != 0 {
			t.Errorf("the customers database kept %d customers, want the transaction on it to roll the customer back", got)
		}

		err = db.Transaction(ctx, func(ctx context.Context) error {
			if err := model.Create(ctx, &Customer{Name: "Kept"}); err != nil {
				return err
			}
			if err := model.Create(ctx, &SupportCase{Subject: "Undone"}); err != nil {
				return err
			}

			return errUndo
		})
		if !errors.Is(err, errUndo) {
			t.Fatal(err)
		}
		if got := rows(t, customers, "connectortest_customers"); got != 1 {
			t.Errorf("the customers database has %d customers, want the customer written outside the other database's transaction", got)
		}
		if got := rows(t, main, "connectortest_support_cases"); got != 0 {
			t.Errorf("the context's database kept %d supportCases, want its transaction to roll the supportCase back", got)
		}
	})
}

func TestAConnectorsErrorFailsTheCallThatAskedForIt(t *testing.T) {
	connected(t, func(t *testing.T, _ context.Context, main, _ *db.DB, _ map[string]*db.DB) {
		ctx := main.Context(t.Context())
		if _, err := model.Query[Customer]().Get(ctx); !errors.Is(err, errNoCustomers) {
			t.Errorf("Get returned %v, want the Connection method's error", err)
		}
		if _, err := model.Query[Customer]().Count(ctx); !errors.Is(err, errNoCustomers) {
			t.Errorf("Count returned %v, want the Connection method's error", err)
		}
		for _, err := range model.Query[Customer]().ChunkByID(ctx, 10) {
			if !errors.Is(err, errNoCustomers) {
				t.Errorf("ChunkByID yielded %v, want the Connection method's error", err)
			}
		}
		if err := model.Create(ctx, &Customer{Name: "Ada"}); !errors.Is(err, errNoCustomers) {
			t.Errorf("Create returned %v, want the Connection method's error", err)
		}
		supportCase := SupportCase{CustomerID: 1, Subject: "Help"}
		if err := model.Create(ctx, &supportCase); err != nil {
			t.Fatal(err)
		}
		if err := model.Load(ctx, &supportCase, "customer"); !errors.Is(err, errNoCustomers) {
			t.Errorf("Load returned %v, want the Connection method's error", err)
		}
	})
}

func TestConnectorsRouteConcurrentCallsByTheirOwnModels(t *testing.T) {
	connected(t, func(t *testing.T, ctx context.Context, _, _ *db.DB, regions map[string]*db.DB) {
		var wg sync.WaitGroup
		errs := make(chan error, 16)
		for i := range 16 {
			region := []string{"eu", "us"}[i%2]
			wg.Go(func() {
				for range 5 {
					shipment := Shipment{Region: region, Total: 1}
					if err := model.Create(ctx, &shipment); err != nil {
						errs <- err
						return
					}
					if _, err := model.Query[Shipment]().WhereEq("id", shipment.ID).Increment(regions[region].Context(ctx), "total", 1); err != nil {
						errs <- err
						return
					}
				}
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}

		for region, conn := range regions {
			if got, err := model.Query[Shipment]().WhereEq("region", region).Sum[int64](conn.Context(ctx), "total"); err != nil || got != 80 {
				t.Errorf("the %s database's shipments total %d, %v, want 80", region, got, err)
			}
		}
	})
}
