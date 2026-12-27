# Union Shapes

`Weasel.Storage` renders the SQL for querying a document member typed as a C# union through
`IUnionSqlDialect`, given a `UnionCaseTest` that says how to recognise one case in the stored JSON.
`UnionShape` is the other half: it derives those tests from the System.Text.Json metadata of the union's
case types (weasel#971). Marten, Polecat and Fisher each had their own copy of this analysis.

System.Text.Json writes a union as its bare active case, with no wrapper and no discriminator, so the JSON
is all there is to tell the cases apart:

- A **primitive case** is recognised by its JSON kind (string, number, boolean, array). Two cases of one
  kind, such as `int` and `long` or `string` and `Guid`, are refused.
- An **object case** is recognised by the properties only the other object cases write (they must be
  absent) and, where that is not enough, by the properties it always writes that another case never does
  (they must be present). Only what the case needs to be told apart is required, so a case that gains a
  property later still matches the rows stored before the change.
- A property only counts as **always written** when nothing can leave it out. Under
  `JsonIgnoreCondition.WhenWritingNull` that means a non-nullable value type or a reference type
  declared not null; under `WhenWritingDefault`, only a reference type declared not null.
- A case the analysis cannot describe, such as a nested union or a type written by a custom converter, is
  refused, and so is every case beside it that it might look like. A dictionary case has no fixed property
  names, so any other object case is refused beside it.

A refused case is never turned into a test that would also match rows of another case.

## Using it

```cs
var shape = UnionShape.For(typeof(Transaction), serializerOptions, enumsAsStrings: false);

// The store's own exception, with Weasel's explanation of what to do about it
UnionCaseTest test = shape.TestFor(typeof(Withdrawn),
    message => new BadLinqExpressionException($"Cannot translate '{expression}' to SQL: {message}"));

var sql = PostgresqlUnionSqlDialect.Instance.TypeTest("d.data", ["Payment"], test);
```

- `UnionShape.For(unionType, options, enumsAsStrings)` reads the cases from the union's public
  constructors and caches the shape per options instance. An overload takes the case types as a list
  and is not cached.
- `TryGetTest(caseType, out test, out refusal)` returns the test, or one sentence saying why the case
  cannot be recognised, naming the cases involved.
- `TestFor(caseType, exceptionFactory)` returns the test or throws whatever the factory builds from the
  refusal.
- `CasesMatching(type)` lists the cases a type test against a base type or an interface stands for.

The analysis never changes the options it is given. Describing a type needs read-only options, so options
that are not read-only yet are copied and the copy is made read-only.
