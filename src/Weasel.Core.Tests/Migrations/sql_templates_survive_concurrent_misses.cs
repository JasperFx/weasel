using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Shouldly;
using Weasel.Sqlite;
using Xunit;

namespace Weasel.Core.Tests.Migrations;

/// <summary>
/// weasel#942: <c>Migrator.Templates</c> was a <c>LightweightCache</c> whose miss path publishes
/// without a CAS, so two threads missing at once could each drop the other's entry -- and a template
/// read from a file with it. The templates now live behind <c>TemplateFor</c>; the old field is a memo
/// in front of it.
/// </summary>
public class sql_templates_survive_concurrent_misses
{
    [Fact]
    public void every_caller_of_a_name_gets_the_same_template_through_either_door()
    {
        const int threads = 8;
        const int names = 2_000;

        var migrator = new SqliteMigrator();
        var seen = new ConcurrentDictionary<string, ConcurrentBag<SqlTemplate>>();
        using var start = new Barrier(threads);

        var workers = Enumerable.Range(0, threads).Select(t => new Thread(() =>
        {
            start.SignalAndWait();
            for (var n = 0; n < names; n++)
            {
                // Every thread walks the names from a different offset, so misses collide.
                var name = $"template_{(n + t * 97) % names}";
                var template = t % 2 == 0 ? migrator.Templates[name] : migrator.TemplateFor(name);
                seen.GetOrAdd(name, _ => []).Add(template);
            }
        })).ToList();

        foreach (var worker in workers) worker.Start();
        foreach (var worker in workers) worker.Join();

        var lost = new List<string>();
        foreach (var (name, templates) in seen)
        {
            var current = migrator.TemplateFor(name);
            if (templates.Any(x => !ReferenceEquals(x, current)) || !ReferenceEquals(migrator.Templates[name], current))
            {
                lost.Add(name);
            }
        }

        lost.ShouldBeEmpty();
    }
}
