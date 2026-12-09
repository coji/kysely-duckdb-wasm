export async function run({ duck, createDb, check }) {
  await duck.registerFileText(
    'people.json',
    JSON.stringify([
      { id: 1, name: 'Alice', city_id: 1 },
      { id: 2, name: 'Bob', city_id: 2 },
      { id: 3, name: 'Carol', city_id: 1 },
    ]),
  )
  await duck.registerFileText('cities.csv', 'id,name\n1,Tokyo\n2,Osaka\n')
  const db = createDb({
    tableMappings: {
      person: `read_json('people.json', columns={'id': 'INTEGER', 'name': 'VARCHAR', 'city_id': 'INTEGER'})`,
      city: `read_csv('cities.csv', header=true, columns={'id': 'INTEGER', 'name': 'VARCHAR'})`,
    },
  })

  check(
    'selectFrom a JSON-mapped table returns every row',
    await db
      .selectFrom('person')
      .select(['id', 'name'])
      .orderBy('id')
      .execute(),
    [
      { id: 1, name: 'Alice' },
      { id: 2, name: 'Bob' },
      { id: 3, name: 'Carol' },
    ],
  )
  check(
    'where filters a mapped table',
    await db.selectFrom('person').select('name').where('id', '=', 2).execute(),
    [{ name: 'Bob' }],
  )
  check(
    'an alias on a mapped table resolves',
    await db
      .selectFrom('person as p')
      .select('p.name')
      .where('p.id', '=', 3)
      .execute(),
    [{ name: 'Carol' }],
  )
  check(
    'a JSON-mapped table joins a CSV-mapped table',
    await db
      .selectFrom('person as p')
      .innerJoin('city as c', 'c.id', 'p.city_id')
      .select(['p.name as person', 'c.name as city'])
      .orderBy('p.id')
      .execute(),
    [
      { person: 'Alice', city: 'Tokyo' },
      { person: 'Bob', city: 'Osaka' },
      { person: 'Carol', city: 'Tokyo' },
    ],
  )
}
