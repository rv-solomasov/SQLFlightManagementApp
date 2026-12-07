# SQLFlightManagementApp

A command-line flight management system on **SQLite**, built for the Databases
and Cloud module of the University of Bath MSc in Computer Science.

It models flights, pilots and destinations as a normalised relational schema.
You can create, read, update, delete and analyse the data through an
interactive menu. All SQL is written by hand, with no ORM.

## Data model

![Entity-relationship diagram](erd.drawio.png)

| Table          | Key columns                                                                 | Constraints |
|----------------|-----------------------------------------------------------------------------|-------------|
| `Pilots`       | `id`, `name`, `license_number`, `flight_hours`                              | `license_number` UNIQUE, `flight_hours >= 0` CHECK |
| `Destinations` | `id`, `city`, `country`, `airport_code`                                     | `airport_code` UNIQUE |
| `Flights`      | `id`, `flight_number`, `source_id`, `destination_id`, `departure_time`, `arrival_time`, `status`, `pilot_id` | `flight_number` UNIQUE; FKs to `Destinations` (twice) and `Pilots` |

Design notes:

- **`Flights` references `Destinations` twice** (source and destination), so
  airports are stored once and reused. This is a role-playing foreign key.
- **`pilot_id` is nullable**, so a flight can be scheduled before a pilot is
  assigned.
- Integrity is enforced in the database with `UNIQUE`, `NOT NULL`, `CHECK`
  and `FOREIGN KEY` constraints, not only in application code.

The source diagram is in [`erd.drawio`](erd.drawio). Seed data is in [`src/`](src/).

## Features

- **CRUD** for flights, pilots and destinations, using parameterised queries
- **Search** on any column
- **Flight summary**: number of flights per pilot, source airport or destination airport
  (`LEFT JOIN` + `GROUP BY`, so destinations or pilots with zero flights still appear)
- **Pilot schedule**: every flight assigned to a pilot
- **Group-by analysis** on any column of any table
- Tables are created and seeded from CSV on first run, and actions are logged

## Run it

Python 3.8+.

```sh
git clone https://github.com/rv-solomasov/SQLFlightManagementApp.git
cd SQLFlightManagementApp
pip install -r requirements.txt
python main.py
```

```
Flight Management System Menu
1) Flights
2) Pilots
3) Destinations
4) Flight Summary
5) Custom Analysis
6) Exit
```

## Code structure

`main.py` is split into three layers:

| Class           | Responsibility                                             |
|-----------------|------------------------------------------------------------|
| `DataClass`     | A generic record: maps column names to values for inserts  |
| `SQLQueries`    | All SQL templates in one place                             |
| `DBOperations`  | Connection handling, table setup, seeding, query execution (inherits `SQLQueries`) |
| `DBUI`          | The interactive CLI menus                                  |

## Tech

Python · SQLite (`sqlite3`) · `tabulate` for table output
