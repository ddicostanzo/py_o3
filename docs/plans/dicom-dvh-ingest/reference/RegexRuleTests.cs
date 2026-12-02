using DVHMetrics.Data;
using DVHMetrics.Models;
using DVHMetrics.UI;
using Serilog;
using Serilog.Core;
using Serilog.Events;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace DVHMetrics.Tests
{
    /// <summary>
    /// Regex rule mode (spec section 3). Swaps the global logger and resets/counts the global regex cache, so runs in
    /// the non-parallel global-state collection.
    /// </summary>
    [Collection(GlobalStateCollection.Name)]
    public class RegexRuleTests
    {
        // Catastrophic backtracking: (a+)+b against a long run of 'a' with no 'b' takes far longer than 100 ms.
        private const string SlowPattern = "(a+)+b";
        private static readonly string SlowId = new string('a', 40);

        private sealed class CaptureSink : ILogEventSink
        {
            public readonly ConcurrentQueue<LogEvent> Events = new ConcurrentQueue<LogEvent>();

            public void Emit(LogEvent logEvent)
            {
                Events.Enqueue(logEvent);
            }
        }

        // ---- Matching semantics ----

        [Theory]
        [InlineData("Lung_L", "lung_[lr]", true)]
        [InlineData("LUNG_R", "lung_[lr]", true)]
        [InlineData("  Lung_L  ", "lung_[lr]", true)]       // ID is trimmed
        [InlineData("Lung_L_PRV", "lung_[lr]", false)]      // whole ID only, no partial match
        [InlineData("xLung_L", "lung_[lr]", false)]
        [InlineData("Lung_L\n", "lung_[lr]", true)]          // trailing newline is trimmed, \z is strict end
        [InlineData("Lung_L", "lung_l|heart", true)]        // alternation is grouped: ^(?:a|b)\z
        [InlineData("Heart_PRV", "lung_l|heart", false)]
        [InlineData("Rectum", " rectum ", true)]             // pattern text is trimmed
        public void Regex_MatchesTheWholeTrimmedIdIgnoringCase(string id, string pattern, bool expected)
        {
            Assert.Equal(expected, StructureIdMatcher.Matches(id, pattern, RuleMode.Regex));
        }

        [Fact]
        public void Regex_IsCultureInvariant()
        {
            var previous = System.Threading.Thread.CurrentThread.CurrentCulture;
            try
            {
                // Turkish culture: culture-sensitive IgnoreCase would not map 'I' to 'i'.
                System.Threading.Thread.CurrentThread.CurrentCulture = new System.Globalization.CultureInfo("tr-TR");
                StructureIdMatcher.ResetRegexCache();
                Assert.True(StructureIdMatcher.Matches("LIVER", "liver", RuleMode.Regex));
            }
            finally
            {
                System.Threading.Thread.CurrentThread.CurrentCulture = previous;
            }
        }

        [Fact]
        public void Regex_NullIdOrBlankPatternNeverMatches()
        {
            Assert.False(StructureIdMatcher.Matches(null, "a", RuleMode.Regex));
            Assert.False(StructureIdMatcher.Matches("a", "  ", RuleMode.Regex));
            Assert.False(new GroupRule(GroupRuleType.Include, RuleMode.Regex, "").Matches("a"));
        }

        [Fact]
        public void InvalidPattern_NeverThrows_IncludeAndExcludeDoNotMatch()
        {
            Assert.False(StructureIdMatcher.Matches("Lung(", "lung(", RuleMode.Regex));
            Assert.False(new GroupRule(GroupRuleType.Include, RuleMode.Regex, "lung(").Matches("Lung("));
            Assert.False(new GroupRule(GroupRuleType.Exclude, RuleMode.Regex, "lung(").Matches("Lung("));
        }

        [Fact]
        public void InvalidExclude_IsTreatedAsNoMatch_InResolve()
        {
            var cohort = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase)
            {
                { "Lung_L", new HashSet<string> { "P1" } },
            };
            var group = new StructureGroup("Lungs");
            group.Rules.Add(new GroupRule(GroupRuleType.Include, RuleMode.BeginsWith, "lung"));
            group.Rules.Add(new GroupRule(GroupRuleType.Exclude, RuleMode.Regex, "[unclosed"));

            MembershipResult result = GroupMembership.Resolve(cohort, new[] { group });

            Assert.Equal(new[] { "Lung_L" }, result.Groups.Single().Members);
        }

        [Fact]
        public void Timeout_IncludeDoesNotMatch_ExcludeMatches()
        {
            Assert.False(new GroupRule(GroupRuleType.Include, RuleMode.Regex, SlowPattern).Matches(SlowId));
            Assert.True(new GroupRule(GroupRuleType.Exclude, RuleMode.Regex, SlowPattern).Matches(SlowId));
            Assert.False(StructureIdMatcher.Matches(SlowId, SlowPattern, RuleMode.Regex));
        }

        [Fact]
        public void Timeout_LogsAWarningOncePerPattern()
        {
            var sink = new CaptureSink();
            ILogger previous = Log.Logger;
            Log.Logger = new LoggerConfiguration().MinimumLevel.Verbose().WriteTo.Sink(sink).CreateLogger();
            try
            {
                StructureIdMatcher.ResetRegexCache();
                new GroupRule(GroupRuleType.Include, RuleMode.Regex, SlowPattern).Matches(SlowId);
                new GroupRule(GroupRuleType.Exclude, RuleMode.Regex, SlowPattern).Matches(SlowId);
                StructureIdMatcher.Matches(SlowId + "a", SlowPattern, RuleMode.Regex);

                List<LogEvent> warnings = sink.Events.Where(e => e.Level == LogEventLevel.Warning
                    && e.RenderMessage().Contains(SlowPattern)).ToList();
                Assert.Single(warnings);

                StructureIdMatcher.ResetRegexCache();   // reset also clears the warn-once set
                StructureIdMatcher.Matches(SlowId, SlowPattern, RuleMode.Regex);
                Assert.Equal(2, sink.Events.Count(e => e.Level == LogEventLevel.Warning && e.RenderMessage().Contains(SlowPattern)));
            }
            finally
            {
                Log.Logger = previous;
            }
        }

        // ---- Cache ----

        [Fact]
        public void CacheTests_RunInACollectionThatIsNeverRunInParallel()
        {
            // The cache tests reset and count the process-wide regex cache, which every other test class that matches a
            // Regex rule also fills. Their collection must run alone, or the counts below are flaky.
            string collection = (string)typeof(RegexRuleTests).CustomAttributes
                .Single(a => a.AttributeType == typeof(CollectionAttribute)).ConstructorArguments[0].Value;
            System.Reflection.CustomAttributeData definition = typeof(RegexRuleTests).Assembly.GetTypes()
                .SelectMany(t => t.CustomAttributes)
                .SingleOrDefault(a => a.AttributeType == typeof(CollectionDefinitionAttribute)
                    && (string)a.ConstructorArguments[0].Value == collection);

            Assert.NotNull(definition);
            Assert.Contains(definition.NamedArguments, n => n.MemberName == nameof(CollectionDefinitionAttribute.DisableParallelization)
                && true.Equals(n.TypedValue.Value));
        }

        [Fact]
        public void CompiledRegex_IsCachedPerPatternText_OutsideTheStaticCache()
        {
            StructureIdMatcher.ResetRegexCache();
            int staticCacheSize = System.Text.RegularExpressions.Regex.CacheSize;

            var first = StructureIdMatcher.GetRegex("bladder_?\\d*");
            var second = StructureIdMatcher.GetRegex("bladder_?\\d*");
            var trimmed = StructureIdMatcher.GetRegex("  bladder_?\\d*  ");

            Assert.NotNull(first);
            Assert.Same(first, second);
            Assert.Same(first, trimmed);
            Assert.Equal(1, StructureIdMatcher.RegexCacheCount);
            Assert.Equal(staticCacheSize, System.Text.RegularExpressions.Regex.CacheSize);
            Assert.Equal(TimeSpan.FromMilliseconds(100), first.MatchTimeout);
            Assert.True(first.Options.HasFlag(System.Text.RegularExpressions.RegexOptions.IgnoreCase));
            Assert.True(first.Options.HasFlag(System.Text.RegularExpressions.RegexOptions.CultureInvariant));

            StructureIdMatcher.ResetRegexCache();
            Assert.Equal(0, StructureIdMatcher.RegexCacheCount);
            Assert.NotSame(first, StructureIdMatcher.GetRegex("bladder_?\\d*"));
        }

        [Theory]
        [InlineData("lung_[lr]", "lung_")]
        [InlineData("Lung?_l", "lun")]
        [InlineData("ab*c", "a")]
        [InlineData("ab{2}", "a")]
        [InlineData("ab+", "ab")]
        [InlineData("lung|heart", "")]
        [InlineData("(lung)", "")]
        [InlineData("\\d+", "")]
        public void LiteralPrefix_IsTheRequiredLiteralStart(string pattern, string expected)
        {
            Assert.Equal(expected, RegexPattern.LiteralPrefix(pattern));
        }

        [Fact]
        public void Prefilter_AgreesWithTheRegex()
        {
            StructureIdMatcher.ResetRegexCache();
            string[] patterns = { "lung_[lr]", "Lung?_l", "k1", "i_x", "ab*c", "organ7(_?[lr])?", "rect.*",
                "ab)?(?:.*", "abc)|(?:.*", "ab{0}c", "{0}", "ab??c", "ab(?-i)C" };
            string[] ids = { "Lung_L", "LUNG_r", "lun_l", "Lu", "", "K1", "K1", "İ_X", "I_x", "ac", "abbbc", "Organ7_L", "organ7", "Rectum", "rec" };
            ids = ids.Concat(new[] { "xyz", "a", "ab", "ac", "abc", "ABC", "abC", "AbC", "abbc", "abcd" }).ToArray();
            foreach (string p in patterns)
            {
                string error;
                System.Text.RegularExpressions.Regex raw = StructureIdMatcher.TryValidateRegex(p, out error)
                    ? new System.Text.RegularExpressions.Regex("^(?:" + p + ")\\z",
                        System.Text.RegularExpressions.RegexOptions.IgnoreCase | System.Text.RegularExpressions.RegexOptions.CultureInvariant)
                    : null;   // invalid patterns never match
                foreach (string id in ids)
                {
                    bool expected = raw != null && raw.IsMatch(id);
                    Assert.True(expected == StructureIdMatcher.Matches(id, p, RuleMode.Regex), p + " vs " + id);
                }
            }
        }

        [Theory]
        [InlineData("abc)|(?:.*")]
        [InlineData("ab)?(?:.*")]
        public void PatternEscapingTheWrapper_IsInvalidEverywhere(string pattern)
        {
            string error;
            Assert.False(StructureIdMatcher.TryValidateRegex(pattern, out error));
            Assert.False(string.IsNullOrEmpty(error));
            Assert.Null(StructureIdMatcher.GetRegex(pattern));
            foreach (string id in new[] { "xyz", "abc", "ab", "Lung_L", "" })
            {
                Assert.False(StructureIdMatcher.Matches(id, pattern, RuleMode.Regex));
                Assert.False(new GroupRule(GroupRuleType.Include, RuleMode.Regex, pattern).Matches(id));
                Assert.False(new GroupRule(GroupRuleType.Exclude, RuleMode.Regex, pattern).Matches(id));
            }

            string json = "{ \"version\": 1, \"groups\": [ { \"name\": \"Wide\", \"rules\": [ { \"type\": \"Include\", \"mode\": \"Regex\", \"text\": \""
                + pattern + "\" } ] } ] }";
            MappingParseResult result = MappingFile.Parse(json);
            Assert.False(result.Success);
            Assert.Contains("\"Wide\"", result.Error);
            Assert.Contains(pattern, result.Error);

            var group = new StructureGroup("Wide");
            group.Rules.Add(new GroupRule(GroupRuleType.Include, RuleMode.Regex, pattern));
            GroupEditorViewModel editor = Editor(group);
            Assert.True(editor.Groups.Single().Rules.Single().HasError);
            Assert.False(editor.CanOk);
        }

        [Fact]
        public void RegexCache_IsBounded()
        {
            StructureIdMatcher.ResetRegexCache();
            for (int i = 0; i < StructureIdMatcher.MaxCachedPatterns + 100; i++)
            {
                StructureIdMatcher.Matches("organ" + i, "organ" + i, RuleMode.Regex);
                Assert.True(StructureIdMatcher.RegexCacheCount <= StructureIdMatcher.MaxCachedPatterns);
            }
            Assert.True(StructureIdMatcher.Matches("organ1", "organ1", RuleMode.Regex));   // still works after eviction
        }

        [Fact]
        public void Timeout_IsNotRemembered_TheMatchIsRetried()
        {
            var rule = new GroupRule(GroupRuleType.Include, RuleMode.Regex, SlowPattern);
            rule.Matches(SlowId);
            var watch = Stopwatch.StartNew();
            Assert.False(rule.Matches(SlowId));
            watch.Stop();
            // A remembered result would return at once; a retried match runs into the 100 ms timeout again.
            Assert.True(watch.ElapsedMilliseconds >= 50, "second call took " + watch.ElapsedMilliseconds + " ms");
        }

        [Fact]
        public void InvalidPattern_GetRegexReturnsNull()
        {
            Assert.Null(StructureIdMatcher.GetRegex("a)"));
        }

        [Fact]
        public void Cache_IsThreadSafe()
        {
            StructureIdMatcher.ResetRegexCache();
            string[] patterns = Enumerable.Range(0, 50).Select(i => "organ" + i + "_?[lr]?").ToArray();
            Parallel.For(0, 2000, i =>
            {
                string p = patterns[i % patterns.Length];
                Assert.True(StructureIdMatcher.Matches("Organ" + (i % patterns.Length) + "_L", p, RuleMode.Regex));
            });
            Assert.Equal(patterns.Length, StructureIdMatcher.RegexCacheCount);
        }

        [Fact]
        public void TryValidateRegex_ReportsInvalidPatterns()
        {
            string error;
            Assert.True(StructureIdMatcher.TryValidateRegex("lung_[lr]", out error));
            Assert.Null(error);
            Assert.False(StructureIdMatcher.TryValidateRegex("lung_[lr", out error));
            Assert.False(string.IsNullOrEmpty(error));
        }

        // ---- Mapping file ----

        [Fact]
        public void MappingFile_RegexRuleRoundTripsAsRegex()
        {
            var group = new StructureGroup("Lungs");
            group.Rules.Add(new GroupRule(GroupRuleType.Exclude, RuleMode.Regex, "lung_[lr]\\d*"));
            string json = MappingFile.FromModel(new[] { group }, null).ToJson();

            Assert.Contains("\"Regex\"", json);
            MappingParseResult result = MappingFile.Parse(json);
            Assert.True(result.Success, result.Error);
            GroupRule rule = result.File.Groups.Single().Rules.Single();
            Assert.Equal(RuleMode.Regex, rule.Mode);
            Assert.Equal(GroupRuleType.Exclude, rule.Type);
            Assert.Equal("lung_[lr]\\d*", rule.Text);
        }

        [Theory]
        [InlineData("regex")]
        [InlineData("REGEX")]
        [InlineData(" Regex ")]
        public void MappingFile_ModeNamesParseCaseInsensitively(string mode)
        {
            string json = "{ \"version\": 1, \"groups\": [ { \"name\": \"G\", \"rules\": [ { \"type\": \"include\", \"mode\": \"" + mode + "\", \"text\": \"a\" } ] } ] }";
            MappingParseResult result = MappingFile.Parse(json);
            Assert.True(result.Success, result.Error);
            Assert.Equal(RuleMode.Regex, result.File.Groups.Single().Rules.Single().Mode);
        }

        [Fact]
        public void MappingFile_InvalidRegex_FailsNamingGroupAndPattern()
        {
            string json = "{ \"version\": 1, \"groups\": [ { \"name\": \"Lungs\", \"rules\": [ { \"type\": \"Include\", \"mode\": \"Regex\", \"text\": \"lung_[lr\" } ] } ] }";
            MappingParseResult result = MappingFile.Parse(json);

            Assert.False(result.Success);
            Assert.Null(result.File);
            Assert.Contains("\"Lungs\"", result.Error);
            Assert.Contains("lung_[lr", result.Error);
        }

        [Fact]
        public void MappingFile_BlankRegexText_IsAnInactiveRuleNotAnError()
        {
            string json = "{ \"version\": 1, \"groups\": [ { \"name\": \"G\", \"rules\": [ { \"type\": \"Include\", \"mode\": \"Regex\", \"text\": \"\" } ] } ] }";
            Assert.True(MappingFile.Parse(json).Success);
        }

        // ---- Filter modes ----

        [Fact]
        public void ToRuleMode_NeverReturnsRegex()
        {
            foreach (StructureFilterMode mode in Enum.GetValues(typeof(StructureFilterMode)))
            {
                Assert.NotEqual(RuleMode.Regex, MainWindowViewModel.ToRuleMode(mode));
            }
            Assert.Equal(RuleMode.BeginsWith, MainWindowViewModel.ToRuleMode(StructureFilterMode.BeginsWith));
            Assert.Equal(RuleMode.Contains, MainWindowViewModel.ToRuleMode(StructureFilterMode.Contains));
            Assert.Equal(RuleMode.EndsWith, MainWindowViewModel.ToRuleMode(StructureFilterMode.EndsWith));
        }

        // ---- Groups editor ----

        private static GroupEditorViewModel Editor(params StructureGroup[] groups)
        {
            var cohort = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase)
            {
                { "Lung_L", new HashSet<string> { "P1" } },
                { "Lung_R", new HashSet<string> { "P2" } },
                { "Heart", new HashSet<string> { "P1", "P2" } },
            };
            return new GroupEditorViewModel(groups, cohort);
        }

        [Fact]
        public void Editor_OffersRegexMode()
        {
            var group = new StructureGroup("Lungs");
            group.Rules.Add(new GroupRule(GroupRuleType.Include, RuleMode.Contains, "lung"));
            RuleDraft rule = Editor(group).Groups.Single().Rules.Single();
            Assert.Contains(RuleMode.Regex, rule.ModeChoices);
        }

        [Fact]
        public void Editor_InvalidRegex_ShowsErrorAndBlocksOkUntilFixed()
        {
            var group = new StructureGroup("Lungs");
            group.Rules.Add(new GroupRule(GroupRuleType.Include, RuleMode.Contains, "lung_[lr"));
            GroupEditorViewModel editor = Editor(group);
            RuleDraft rule = editor.Groups.Single().Rules.Single();
            Assert.False(rule.HasError);
            Assert.True(editor.CanOk);

            var changed = new List<string>();
            rule.PropertyChanged += (s, e) => changed.Add(e.PropertyName);
            rule.Mode = RuleMode.Regex;

            Assert.True(rule.HasError);
            Assert.False(string.IsNullOrEmpty(rule.Error));
            Assert.Contains(nameof(RuleDraft.Error), changed);
            Assert.True(editor.HasRuleErrors);
            Assert.False(editor.CanOk);
            Assert.False(editor.OkCommand.CanExecute(null));

            rule.Text = "lung_[lr]";
            Assert.False(rule.HasError);
            Assert.Null(rule.Error);
            Assert.True(editor.CanOk);
            editor.SelectedGroup = editor.Groups.Single();
            Assert.Equal(new[] { "Lung_L", "Lung_R" }, editor.PreviewMembers.Select(m => m.Id).OrderBy(x => x).ToArray());
        }

        [Fact]
        public void Editor_InvalidRegex_RemovingTheRuleUnblocksOk()
        {
            var group = new StructureGroup("Lungs");
            group.Rules.Add(new GroupRule(GroupRuleType.Include, RuleMode.Regex, "(unclosed"));
            GroupEditorViewModel editor = Editor(group);
            Assert.False(editor.CanOk);
            Assert.True(editor.Groups.Single().Rules.Single().HasError);

            editor.SelectedGroup = editor.Groups.Single();
            editor.SelectedRule = editor.SelectedGroup.Rules.Single();
            editor.RemoveRuleCommand.Execute(null);

            Assert.False(editor.HasRuleErrors);
            Assert.True(editor.CanOk);
        }

        [Fact]
        public void Editor_InvalidRegexInAnotherGroup_StillBlocksOk()
        {
            var bad = new StructureGroup("Bad");
            bad.Rules.Add(new GroupRule(GroupRuleType.Exclude, RuleMode.Regex, "*x"));
            var good = new StructureGroup("Good");
            GroupEditorViewModel editor = Editor(good, bad);
            editor.SelectedGroup = editor.Groups.First();
            Assert.True(editor.HasRuleErrors);
            Assert.False(editor.CanOk);
        }

        // ---- Performance ----

        private const int TimingRuns = 5;

        private static Dictionary<string, HashSet<string>> SyntheticCohort(string[] organs)
        {
            var cohort = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
            var rnd = new Random(42);
            for (int i = 0; cohort.Count < 5000; i++)
            {
                string id = organs[rnd.Next(organs.Length)] + (rnd.Next(3) == 0 ? "_L" : rnd.Next(2) == 0 ? "_R" : "") + "_" + i;
                cohort[id] = new HashSet<string> { "P" + (i % 300) };
            }
            return cohort;
        }

        private static List<StructureGroup> SyntheticGroups(string[] organs)
        {
            var groups = new List<StructureGroup>();
            for (int g = 0; g < 20; g++)
            {
                var group = new StructureGroup("Group " + g);
                for (int r = 0; r < 4; r++)
                {
                    group.Rules.Add(new GroupRule(GroupRuleType.Include, RuleMode.Regex, organs[g * 5 + r] + "(_?[lr])?(_\\d+)?"));
                }
                group.Rules.Add(new GroupRule(GroupRuleType.Exclude, RuleMode.Regex, ".*_(prv|opt)\\d*"));
                groups.Add(group);
            }
            Assert.Equal(100, groups.Sum(g => g.Rules.Count));
            return groups;
        }

        [Fact]
        public void Resolve_5000Ids_100RegexRules_Warm_Under200ms()
        {
            string[] organs = Enumerable.Range(0, 100).Select(i => "organ" + i).ToArray();
            var cohort = SyntheticCohort(organs);
            var groups = SyntheticGroups(organs);
            GroupMembership.Resolve(cohort, groups);   // warm-up: parses and caches the patterns

            long best = long.MaxValue;
            MembershipResult result = null;
            for (int run = 0; run < TimingRuns; run++)
            {
                var watch = Stopwatch.StartNew();
                result = GroupMembership.Resolve(cohort, groups);
                best = Math.Min(best, watch.ElapsedMilliseconds);
            }

            Assert.True(result.Groups.Sum(g => g.Members.Count) > 0);
            Assert.True(best < 200, "Resolve took " + best + " ms (best of " + TimingRuns + ")");
        }

        [Fact]
        public void Resolve_5000Ids_100RegexRules_OneRuleEdited_Under200ms()
        {
            // The editor keystroke case: every pattern is known except the one just typed.
            string[] organs = Enumerable.Range(0, 100).Select(i => "organ" + i).ToArray();
            var cohort = SyntheticCohort(organs);
            var groups = SyntheticGroups(organs);
            GroupMembership.Resolve(cohort, groups);
            GroupRule edited = groups[7].Rules[2];

            long best = long.MaxValue;
            for (int run = 0; run < TimingRuns; run++)
            {
                edited.Text = "organ37(_?[lr])?(_\\d+)?(_v" + run + "_" + Guid.NewGuid().ToString("N") + ")?";
                var watch = Stopwatch.StartNew();
                MembershipResult result = GroupMembership.Resolve(cohort, groups);
                best = Math.Min(best, watch.ElapsedMilliseconds);
                Assert.Contains(result.Groups[7].Members, id => id.StartsWith("organ37", StringComparison.OrdinalIgnoreCase));
            }

            Assert.True(best < 200, "Resolve after an edit took " + best + " ms (best of " + TimingRuns + ")");
        }
    }
}
