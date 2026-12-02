using DVHMetrics.Data;
using DVHMetrics.Models;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.Serialization.Json;
using System.Text;
using System.Xml;
using System.Xml.Linq;
using Xunit;

namespace DVHMetrics.Tests
{
    /// <summary>
    /// Checks every shipped template (src/DVHMetrics/Templates/*.json, copied to the test output's Templates
    /// folder by the test project): it parses with nothing skipped, every Regex compiles, the targets section
    /// is exactly the 10 target metrics, and the file holds metric texts only (no limits or pass/fail values).
    /// </summary>
    public class ShippedTemplatesTests
    {
        private static readonly string[] TargetMetrics =
        {
            "D0.03cc[cGy]", "DMean[cGy]", "D100%[cGy]", "DMedian[cGy]", "D99%[cGy]",
            "D98%[cGy]", "D95%[cGy]", "D90%[cGy]", "D80%[cGy]", "D50%[cGy]",
        };

        private static readonly string[] ConventionalTemplates =
        {
            "Default", "Thorax", "Head and Neck", "Pelvis - Prostate", "Pelvis - Gyn",
            "Pelvis - Rectum and Anus", "Breast", "CNS - Brain", "Abdomen",
        };

        private static readonly string[] StereotacticTemplates =
        {
            "SBRT - Lung", "SBRT - Spine", "SBRT - Liver", "SBRT - Pancreas", "SBRT - Prostate",
            "SBRT - Kidney and Adrenal", "SRS - Brain",
        };

        // Every JSON key a template may contain. Anything else (e.g. "limit", "max", "pass") is rejected.
        private static readonly HashSet<string> AllowedKeys = new HashSet<string>(StringComparer.Ordinal)
        {
            "version", "groups", "structures", "targets", "name", "rules", "members", "priority",
            "objectives", "type", "mode", "text", "id", "PTV", "CTV", "GTV",
        };

        private static string TemplatesFolder => Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Templates");

        public static IEnumerable<object[]> TemplateFiles()
        {
            return Directory.Exists(TemplatesFolder)
                ? Directory.GetFiles(TemplatesFolder, "*.json").OrderBy(f => f, StringComparer.OrdinalIgnoreCase).Select(f => new object[] { Path.GetFileName(f) })
                : Enumerable.Empty<object[]>();
        }

        private static string ReadTemplate(string fileName)
        {
            return File.ReadAllText(Path.Combine(TemplatesFolder, fileName), Encoding.UTF8);
        }

        private static MappingFile ParseTemplate(string fileName)
        {
            MappingParseResult result = MappingFile.Parse(ReadTemplate(fileName));
            Assert.True(result.Success, fileName + ": " + result.Error);
            return result.File;
        }

        [Fact]
        public void TheDefaultAndConventionalTemplates_AreShipped()
        {
            foreach (string name in ConventionalTemplates)
            {
                Assert.True(File.Exists(Path.Combine(TemplatesFolder, name + ".json")), "Missing template " + name + ".json in " + TemplatesFolder);
            }
        }

        [Fact]
        public void TheSbrtAndSrsTemplates_AreShipped()
        {
            foreach (string name in StereotacticTemplates)
            {
                Assert.True(File.Exists(Path.Combine(TemplatesFolder, name + ".json")), "Missing template " + name + ".json in " + TemplatesFolder);
            }
        }

        [Fact]
        public void GroupsWithTheSameName_HaveIdenticalRulesInEveryTemplate()
        {
            // Spec section 7: same-name groups must merge cleanly (e.g. Thorax + SBRT - Lung, CNS - Brain + SRS - Brain).
            var rulesByGroup = new Dictionary<string, KeyValuePair<string, string>>(StringComparer.OrdinalIgnoreCase);
            foreach (object[] row in TemplateFiles())
            {
                string fileName = (string)row[0];
                foreach (MappingGroup group in ParseTemplate(fileName).Groups)
                {
                    string rules = string.Join(" || ", group.Rules.Select(r => r.Type + " " + r.Mode + " " + r.Text));
                    KeyValuePair<string, string> first;
                    if (rulesByGroup.TryGetValue(group.Name, out first))
                    {
                        Assert.True(first.Value == rules, "Group " + group.Name + " has different rules in " + first.Key + " and " + fileName + ".");
                    }
                    else
                    {
                        rulesByGroup.Add(group.Name, new KeyValuePair<string, string>(fileName, rules));
                    }
                }
            }
        }

        [Fact]
        public void Default_HoldsOnlyTheTargetMetrics()
        {
            MappingFile file = ParseTemplate("Default.json");
            Assert.Empty(file.Groups);
            Assert.Empty(file.Structures);
            foreach (TargetType type in new[] { TargetType.PTV, TargetType.CTV, TargetType.GTV })
            {
                Assert.Equal(TargetMetrics, file.GetTargetObjectives(type));
            }
        }

        [Theory]
        [MemberData(nameof(TemplateFiles))]
        public void Template_ParsesWithNothingSkipped(string fileName)
        {
            MappingParseResult result = MappingFile.Parse(ReadTemplate(fileName));
            Assert.True(result.Success, fileName + ": " + result.Error);
            Assert.Empty(result.SkippedObjectives.Select(s => s.Owner + ": " + s.Text));
        }

        [Theory]
        [MemberData(nameof(TemplateFiles))]
        public void Template_TargetsAreExactlyTheTenTargetMetrics(string fileName)
        {
            MappingFile file = ParseTemplate(fileName);
            Assert.Equal(3, file.Targets.Count);
            foreach (TargetType type in new[] { TargetType.PTV, TargetType.CTV, TargetType.GTV })
            {
                Assert.Equal(TargetMetrics, file.GetTargetObjectives(type));
            }
        }

        [Theory]
        [MemberData(nameof(TemplateFiles))]
        public void Template_EveryRuleIsAValidRegex(string fileName)
        {
            MappingFile file = ParseTemplate(fileName);
            foreach (MappingGroup group in file.Groups)
            {
                Assert.NotEmpty(group.Rules);
                Assert.Contains(group.Rules, r => r.Type == GroupRuleType.Include);
                foreach (GroupRule rule in group.Rules)
                {
                    Assert.Equal(RuleMode.Regex, rule.Mode);
                    string error;
                    Assert.False(string.IsNullOrWhiteSpace(rule.Text), group.Name + " has a blank rule.");
                    Assert.True(StructureIdMatcher.TryValidateRegex(rule.Text, out error), group.Name + ": " + rule.Text + ": " + error);
                }
            }
        }

        [Theory]
        [MemberData(nameof(TemplateFiles))]
        public void Template_HoldsMetricTextsOnly_NoLimitsOrPassFailValues(string fileName)
        {
            XElement root;
            byte[] bytes = Encoding.UTF8.GetBytes(ReadTemplate(fileName).TrimStart('﻿'));
            using (XmlDictionaryReader reader = JsonReaderWriterFactory.CreateJsonReader(bytes, XmlDictionaryReaderQuotas.Max))
            {
                root = XElement.Load(reader);
            }
            foreach (XElement element in root.Descendants())
            {
                if (element.Name.LocalName == "item")
                {
                    continue;
                }
                string key = (string)element.Attribute("item") ?? element.Name.LocalName;
                Assert.True(AllowedKeys.Contains(key), fileName + " has an unexpected key \"" + key + "\".");
            }

            MappingFile file = ParseTemplate(fileName);
            IEnumerable<string> objectives = file.Groups.SelectMany(g => g.Objectives)
                .Concat(file.Structures.SelectMany(s => s.Objectives))
                .Concat(file.Targets.Values.SelectMany(v => v));
            foreach (string text in objectives)
            {
                string canonical;
                string error;
                Assert.True(MetricText.TryParse(text, out canonical, out error), fileName + ": " + text + ": " + error);
                Assert.Equal(canonical, text);
            }
            // The raw objective strings are the canonical metric texts (no comparison operators or numbers appended).
            foreach (XElement objectiveArray in root.Descendants().Where(e => e.Name.LocalName == "objectives"))
            {
                foreach (XElement item in objectiveArray.Elements())
                {
                    string canonical;
                    string error;
                    Assert.True(MetricText.TryParse(item.Value, out canonical, out error), fileName + ": " + item.Value + ": " + error);
                    Assert.Equal(canonical, item.Value);
                }
            }
        }

        [Theory]
        [MemberData(nameof(TemplateFiles))]
        public void Template_GroupsHaveNoExplicitMembersOrPriorityIds(string fileName)
        {
            MappingFile file = ParseTemplate(fileName);
            foreach (MappingGroup group in file.Groups)
            {
                Assert.Empty(group.Members);
                Assert.Empty(group.Priority);
                Assert.NotEmpty(group.Objectives);
            }
            Assert.Empty(file.Structures);
        }

        // ---- REFERENCES.md (spec section 7): template -> group -> metric -> source constraint -> citation -> status.
        // Layout read here: "## Template: <name>" / "### Group: <name>" headings, and "## Targets (every template)" /
        // "### Target: <PTV|CTV|GTV>"; each entry is a table row "| `<metric>` | constraint | citation | quote | status |".

        private const string ReferencesFileName = "REFERENCES.md";
        private const string TargetsHeading = "## Targets (every template)";
        private const string TargetsKey = "(targets)";

        private sealed class ReferenceEntry
        {
            public string Template;
            public string Group;
            public string Metric;
            public string Citation;
            public string Status;
            public int Line;

            public string Where => ReferencesFileName + " line " + Line + " (" + Template + " / " + Group + " / " + Metric + ")";
        }

        private static string FindReferencesFile()
        {
            string copied = Path.Combine(TemplatesFolder, ReferencesFileName);
            if (File.Exists(copied))
            {
                return copied;
            }
            // Fallback when the test output is not next to the copied Templates folder: walk up to the source tree.
            for (DirectoryInfo dir = new DirectoryInfo(AppDomain.CurrentDomain.BaseDirectory); dir != null; dir = dir.Parent)
            {
                string source = Path.Combine(dir.FullName, "src", "DVHMetrics", "Templates", ReferencesFileName);
                if (File.Exists(source))
                {
                    return source;
                }
            }
            return copied;
        }

        private static List<ReferenceEntry> ReadReferences()
        {
            string path = FindReferencesFile();
            Assert.True(File.Exists(path), "Missing " + ReferencesFileName + " (looked in " + TemplatesFolder + " and the source tree).");
            var entries = new List<ReferenceEntry>();
            string template = null;
            string group = null;
            string[] lines = File.ReadAllLines(path, Encoding.UTF8);
            for (int i = 0; i < lines.Length; i++)
            {
                string line = lines[i].Trim();
                if (line.StartsWith("## ", StringComparison.Ordinal))
                {
                    group = null;
                    template = line.StartsWith("## Template: ", StringComparison.Ordinal) ? line.Substring("## Template: ".Length).Trim()
                        : line == TargetsHeading ? TargetsKey
                        : null;
                    continue;
                }
                if (line.StartsWith("### ", StringComparison.Ordinal))
                {
                    group = line.StartsWith("### Group: ", StringComparison.Ordinal) ? line.Substring("### Group: ".Length).Trim()
                        : line.StartsWith("### Target: ", StringComparison.Ordinal) ? line.Substring("### Target: ".Length).Trim()
                        : null;
                    continue;
                }
                if (template == null || group == null || !line.StartsWith("| `", StringComparison.Ordinal))
                {
                    continue;
                }
                string[] cells = line.Trim().TrimStart('|').TrimEnd('|').Split('|');
                Assert.True(cells.Length == 5, ReferencesFileName + " line " + (i + 1) + " has " + cells.Length + " cells, expected 5: " + line);
                entries.Add(new ReferenceEntry
                {
                    Template = template,
                    Group = group,
                    Metric = cells[0].Trim().Trim('`'),
                    Citation = cells[2].Trim(),
                    Status = cells[4].Trim(),
                    Line = i + 1,
                });
            }
            return entries;
        }

        private static IEnumerable<Tuple<string, string, string>> ShippedMetrics()
        {
            foreach (object[] row in TemplateFiles())
            {
                string fileName = (string)row[0];
                string template = Path.GetFileNameWithoutExtension(fileName);
                MappingFile file = ParseTemplate(fileName);
                foreach (MappingGroup group in file.Groups)
                {
                    foreach (string metric in group.Objectives)
                    {
                        yield return Tuple.Create(template, group.Name, metric);
                    }
                }
                foreach (TargetType type in new[] { TargetType.PTV, TargetType.CTV, TargetType.GTV })
                {
                    foreach (string metric in file.GetTargetObjectives(type))
                    {
                        yield return Tuple.Create(TargetsKey, type.ToString(), metric);
                    }
                }
            }
        }

        private static string Key(string template, string group, string metric)
        {
            return template + " / " + group + " / " + metric;
        }

        [Fact]
        public void References_ListEveryTemplateGroupAndMetric()
        {
            Assert.NotEmpty(TemplateFiles());
            var listed = new HashSet<string>(ReadReferences().Select(e => Key(e.Template, e.Group, e.Metric)), StringComparer.Ordinal);
            List<string> missing = ShippedMetrics().Select(m => Key(m.Item1, m.Item2, m.Item3)).Distinct()
                .Where(k => !listed.Contains(k)).ToList();
            Assert.True(missing.Count == 0, missing.Count + " shipped metrics have no " + ReferencesFileName + " entry, e.g. " + string.Join("; ", missing.Take(10)));
        }

        [Fact]
        public void References_EveryEntryIsAShippedMetric()
        {
            var shipped = new HashSet<string>(ShippedMetrics().Select(m => Key(m.Item1, m.Item2, m.Item3)), StringComparer.Ordinal);
            List<string> stale = ReadReferences().Where(e => !shipped.Contains(Key(e.Template, e.Group, e.Metric))).Select(e => e.Where).ToList();
            Assert.True(stale.Count == 0, stale.Count + " entries name a template/group/metric that is not shipped, e.g. " + string.Join("; ", stale.Take(10)));
        }

        [Fact]
        public void References_EveryEntryNotMarkedUnverified_HasADoiOrPmid()
        {
            var doiOrPmid = new System.Text.RegularExpressions.Regex(@"\b10\.\d{4,9}/\S+|\bPMID:?\s*\d{5,9}\b");
            List<ReferenceEntry> entries = ReadReferences();
            Assert.NotEmpty(entries);
            foreach (ReferenceEntry entry in entries)
            {
                bool unverified = entry.Status.StartsWith("unverified: ", StringComparison.Ordinal) && entry.Status.Length > "unverified: ".Length;
                Assert.True(unverified || entry.Status == "verified", entry.Where + ": status must be 'verified' or 'unverified: <reason>', not '" + entry.Status + "'.");
                if (!unverified)
                {
                    Assert.True(doiOrPmid.IsMatch(entry.Citation), entry.Where + " is marked verified but its citation has no DOI or PMID: " + entry.Citation);
                }
            }
        }

        // ---- Rule invariants against the hand-written fixture (spec section 7). ----
        // Fixtures\StructureIdVariants.txt: "<ID> => <Group>" / "<ID> => -" lines and "!exclude <name> | in: ... | out: ..." lines.

        private const string NoGroup = "-";

        /// <summary>Global exclude names in the order a plain group lists them (gen_templates.py EXCLUDES_PLAIN).</summary>
        private static readonly string[] GlobalExcludeNames = { "start", "opt", "tokens", "prv", "target", "plus", "minus" };

        private sealed class FixtureExclude
        {
            public string Name;
            public List<string> In = new List<string>();
            public List<string> Out = new List<string>();
        }

        private sealed class Fixture
        {
            public List<KeyValuePair<string, string>> Expected = new List<KeyValuePair<string, string>>();
            public List<FixtureExclude> Excludes = new List<FixtureExclude>();

            public IEnumerable<string> Ids => Expected.Select(e => e.Key)
                .Concat(Excludes.SelectMany(x => x.In.Concat(x.Out)))
                .Distinct(StringComparer.OrdinalIgnoreCase);
        }

        private static Fixture ReadFixture()
        {
            string path = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Fixtures", "StructureIdVariants.txt");
            Assert.True(File.Exists(path), "Missing fixture " + path);
            var fixture = new Fixture();
            foreach (string raw in File.ReadAllLines(path, Encoding.UTF8))
            {
                string line = raw.Trim();
                if (line.Length == 0 || line.StartsWith("#", StringComparison.Ordinal))
                {
                    continue;
                }
                if (line.StartsWith("!exclude ", StringComparison.Ordinal))
                {
                    string[] parts = line.Substring("!exclude ".Length).Split('|');
                    Assert.True(parts.Length == 3, "Bad fixture line: " + line);
                    var exclude = new FixtureExclude { Name = parts[0].Trim() };
                    exclude.In.AddRange(FixtureList(parts[1], "in:", line));
                    exclude.Out.AddRange(FixtureList(parts[2], "out:", line));
                    fixture.Excludes.Add(exclude);
                    continue;
                }
                int arrow = line.LastIndexOf("=>", StringComparison.Ordinal);
                Assert.True(arrow > 0, "Bad fixture line: " + line);
                fixture.Expected.Add(new KeyValuePair<string, string>(line.Substring(0, arrow).Trim(), line.Substring(arrow + 2).Trim()));
            }
            Assert.NotEmpty(fixture.Expected);
            List<string> duplicates = fixture.Expected.GroupBy(e => e.Key, StringComparer.OrdinalIgnoreCase).Where(g => g.Count() > 1).Select(g => g.Key).ToList();
            Assert.True(duplicates.Count == 0, "Fixture lists these IDs twice (IDs are case-insensitive): " + string.Join(", ", duplicates));
            return fixture;
        }

        private static IEnumerable<string> FixtureList(string part, string label, string line)
        {
            string text = part.Trim();
            Assert.True(text.StartsWith(label, StringComparison.Ordinal), "Expected '" + label + "' in fixture line: " + line);
            return text.Substring(label.Length).Split(';').Select(s => s.Trim()).Where(s => s.Length > 0);
        }

        private static List<KeyValuePair<string, MappingFile>> AllTemplates()
        {
            List<KeyValuePair<string, MappingFile>> templates = TemplateFiles()
                .Select(row => (string)row[0])
                .Select(f => new KeyValuePair<string, MappingFile>(Path.GetFileNameWithoutExtension(f), ParseTemplate(f)))
                .ToList();
            Assert.NotEmpty(templates);
            return templates;
        }

        private static Dictionary<string, HashSet<string>> CohortOf(IEnumerable<string> ids)
        {
            var cohort = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
            foreach (string id in ids)
            {
                cohort[id] = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "P1" };
            }
            return cohort;
        }

        private static Dictionary<string, string> OwnerById(MembershipResult result)
        {
            var owner = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (ResolvedGroup group in result.Groups)
            {
                foreach (string id in group.Members)
                {
                    owner[id] = group.Group.Name;
                }
            }
            return owner;
        }

        [Fact]
        public void Fixture_HoldsGenericNamesOnly_NoDatesOrRecordNumbers()
        {
            // The fixture is hand-written; this guards against pasting clinic IDs (dates, long digit runs, free text).
            var suspicious = new System.Text.RegularExpressions.Regex(@"\d{3,}|\d{1,2}[/\-.]\d{1,2}[/\-.]\d{2,4}|[^A-Za-z0-9 _.,+\-]");
            foreach (string id in ReadFixture().Ids)
            {
                Assert.False(suspicious.IsMatch(id), "Fixture ID '" + id + "' looks like a date, a record number or free text.");
                Assert.True(id.Length <= 40, "Fixture ID '" + id + "' is too long for a generic name.");
            }
        }

        [Fact]
        public void Fixture_ListsEveryShippedGroupNameAsItsOwnId()
        {
            Dictionary<string, string> expected = ReadFixture().Expected.ToDictionary(e => e.Key, e => e.Value, StringComparer.OrdinalIgnoreCase);
            foreach (var template in AllTemplates())
            {
                foreach (MappingGroup group in template.Value.Groups)
                {
                    string target;
                    Assert.True(expected.TryGetValue(group.Name, out target), "Fixture has no line for group name " + group.Name + " (" + template.Key + ").");
                    Assert.Equal(group.Name, target);
                }
            }
        }

        [Fact]
        public void Fixture_NamesOnlyShippedGroups()
        {
            var names = new HashSet<string>(AllTemplates().SelectMany(t => t.Value.Groups).Select(g => g.Name), StringComparer.Ordinal);
            foreach (var entry in ReadFixture().Expected.Where(e => e.Value != NoGroup))
            {
                Assert.True(names.Contains(entry.Value), "Fixture line '" + entry.Key + " => " + entry.Value + "' names a group no template ships.");
            }
        }

        [Fact]
        public void EveryTemplate_NoTwoGroupsClaimTheSameFixtureId()
        {
            List<string> ids = ReadFixture().Ids.ToList();
            foreach (var template in AllTemplates())
            {
                MembershipResult result = GroupMembership.Resolve(CohortOf(ids), template.Value.Groups.Select(g => g.ToStructureGroup()));
                Assert.True(result.Overlaps.Count == 0, template.Key + ": " + string.Join("; ",
                    result.Overlaps.Take(10).Select(o => "'" + o.StructureId + "' in " + o.Winner.Name + " and " + o.Loser.Name)));
            }
        }

        [Fact]
        public void EveryGroupWhoseNameIsAFixtureId_MatchesIt()
        {
            var ids = new HashSet<string>(ReadFixture().Ids, StringComparer.OrdinalIgnoreCase);
            foreach (var template in AllTemplates())
            {
                MembershipResult result = GroupMembership.Resolve(CohortOf(ids), template.Value.Groups.Select(g => g.ToStructureGroup()));
                foreach (ResolvedGroup group in result.Groups.Where(g => ids.Contains(g.Group.Name)))
                {
                    Assert.True(group.Members.Contains(group.Group.Name, StringComparer.OrdinalIgnoreCase),
                        template.Key + ": group " + group.Group.Name + " does not own the ID '" + group.Group.Name + "'.");
                }
            }
        }

        [Fact]
        public void EveryFixtureId_LandsInItsExpectedGroup_InEveryTemplateThatHasIt()
        {
            Fixture fixture = ReadFixture();
            var failures = new List<string>();
            foreach (var template in AllTemplates())
            {
                MembershipResult result = GroupMembership.Resolve(CohortOf(fixture.Ids), template.Value.Groups.Select(g => g.ToStructureGroup()));
                Dictionary<string, string> owner = OwnerById(result);
                var names = new HashSet<string>(template.Value.Groups.Select(g => g.Name), StringComparer.Ordinal);
                foreach (var entry in fixture.Expected)
                {
                    string actual;
                    owner.TryGetValue(entry.Key, out actual);
                    string expected = entry.Value != NoGroup && names.Contains(entry.Value) ? entry.Value : null;
                    if (!string.Equals(expected, actual, StringComparison.Ordinal))
                    {
                        failures.Add(template.Key + ": '" + entry.Key + "' expected " + (expected ?? "no group") + ", got " + (actual ?? "no group"));
                    }
                }
            }
            Assert.True(failures.Count == 0, failures.Count + " fixture mismatches, e.g. " + string.Join("; ", failures.Take(15)));
        }

        /// <summary>The plain-group exclude list (7 rules, in <see cref="GlobalExcludeNames"/> order), taken from Rectum.</summary>
        private static List<string> PlainExcludes()
        {
            MappingGroup rectum = AllTemplates().SelectMany(t => t.Value.Groups).First(g => g.Name == "Rectum");
            List<string> excludes = rectum.Rules.Where(r => r.Type == GroupRuleType.Exclude).Select(r => r.Text).ToList();
            Assert.Equal(GlobalExcludeNames.Length, excludes.Count);
            return excludes;
        }

        [Fact]
        public void EveryGroup_CarriesTheGlobalExcludes_PlainPrvOrBooleanSet()
        {
            List<string> plain = PlainExcludes();
            Func<string[], List<string>> without = skip => plain.Where((t, i) => !skip.Contains(GlobalExcludeNames[i])).ToList();
            var allowed = new[]
            {
                plain,
                without(new[] { "prv" }),                // PRV groups (SpinalCord_PRV, ...)
                without(new[] { "target", "minus" }),    // Boolean groups (Lungs-GTV, Body-PTV, ...)
            };
            foreach (var template in AllTemplates())
            {
                foreach (MappingGroup group in template.Value.Groups)
                {
                    List<string> excludes = group.Rules.Where(r => r.Type == GroupRuleType.Exclude).Select(r => r.Text).ToList();
                    Assert.True(allowed.Any(a => a.SequenceEqual(excludes, StringComparer.Ordinal)),
                        template.Key + ": group " + group.Name + " does not carry one of the three global exclude sets.");
                    // Rule order: the plain-name Include first, the numbered-variant Include second, then the excludes.
                    Assert.Equal(new[] { GroupRuleType.Include, GroupRuleType.Include }, group.Rules.Take(2).Select(r => r.Type));
                    Assert.All(group.Rules.Skip(2), r => Assert.Equal(GroupRuleType.Exclude, r.Type));
                }
            }
        }

        [Fact]
        public void EachGlobalExclude_HasPositiveAndNegativeFixtureCases()
        {
            List<string> plain = PlainExcludes();
            List<FixtureExclude> cases = ReadFixture().Excludes;
            Assert.Equal(GlobalExcludeNames.OrderBy(n => n, StringComparer.Ordinal), cases.Select(c => c.Name).OrderBy(n => n, StringComparer.Ordinal));
            foreach (FixtureExclude c in cases)
            {
                Assert.NotEmpty(c.In);
                Assert.NotEmpty(c.Out);
                var rule = new GroupRule(GroupRuleType.Exclude, RuleMode.Regex, plain[Array.IndexOf(GlobalExcludeNames, c.Name)]);
                foreach (string id in c.In)
                {
                    Assert.False(rule.Matches(id), "Exclude '" + c.Name + "' should not match '" + id + "'.");
                }
                foreach (string id in c.Out)
                {
                    Assert.True(rule.Matches(id), "Exclude '" + c.Name + "' should match '" + id + "'.");
                }
            }
        }

        [Theory]
        [InlineData("opt", "OpticNerve", "PTV_opt")]
        [InlineData("minus", "Parotid-L", "Bowel-PTV")]
        [InlineData("start", "Rectum", "zRectum")]
        [InlineData("tokens", "Shoulder_L", "CordRing")]
        [InlineData("prv", "Cord", "CordPV")]
        [InlineData("target", "Lungs", "PTV70")]
        [InlineData("plus", "Heart", "Heart+Peri")]
        public void GlobalExclude_KeyCases_AreInTheFixture(string exclude, string kept, string removed)
        {
            FixtureExclude c = ReadFixture().Excludes.Single(x => x.Name == exclude);
            Assert.Contains(kept, c.In);
            Assert.Contains(removed, c.Out);
        }

        [Fact]
        public void Rectum_ResolvesBeforeRectum1_PlainRuleBeforeNumberedRule()
        {
            Fixture fixture = ReadFixture();
            Assert.Contains(fixture.Expected, e => e.Key == "Rectum" && e.Value == "Rectum");
            Assert.Contains(fixture.Expected, e => e.Key == "Rectum1" && e.Value == "Rectum");
            // Rectum1 is in more patients, so only the rule order can put Rectum first.
            Dictionary<string, HashSet<string>> cohort = CohortOf(fixture.Ids);
            cohort["Rectum1"] = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "P1", "P2", "P3", "P4" };
            List<KeyValuePair<string, MappingFile>> withRectum = AllTemplates().Where(t => t.Value.Groups.Any(g => g.Name == "Rectum")).ToList();
            Assert.NotEmpty(withRectum);
            foreach (var template in withRectum)
            {
                MembershipResult result = GroupMembership.Resolve(cohort, template.Value.Groups.Select(g => g.ToStructureGroup()));
                List<string> members = result.Groups.Single(g => g.Group.Name == "Rectum").Members.ToList();
                int plain = members.IndexOf("Rectum");
                int numbered = members.IndexOf("Rectum1");
                Assert.True(plain >= 0 && numbered >= 0, template.Key + ": Rectum and Rectum1 must both be members.");
                Assert.True(plain < numbered, template.Key + ": Rectum must come before Rectum1.");
            }
        }

        public static IEnumerable<object[]> CombinedTemplatePairs()
        {
            // Spec section 7: templates expected to be combined, and every template + Default.
            var pairs = new List<object[]>
            {
                new object[] { "Thorax", "SBRT - Lung" },
                new object[] { "Abdomen", "SBRT - Liver" },
                new object[] { "Abdomen", "SBRT - Pancreas" },
                new object[] { "CNS - Brain", "SRS - Brain" },
            };
            pairs.AddRange(ConventionalTemplates.Concat(StereotacticTemplates).Where(t => t != "Default").Select(t => new object[] { t, "Default" }));
            return pairs;
        }

        [Theory]
        [MemberData(nameof(CombinedTemplatePairs))]
        public void CombinedTemplates_DefineSameNameGroupsAndTargetsIdentically(string first, string second)
        {
            MappingFile a = ParseTemplate(first + ".json");
            MappingFile b = ParseTemplate(second + ".json");
            foreach (MappingGroup groupA in a.Groups)
            {
                MappingGroup groupB = b.Groups.SingleOrDefault(g => string.Equals(g.Name, groupA.Name, StringComparison.OrdinalIgnoreCase));
                if (groupB == null)
                {
                    continue;
                }
                Assert.Equal(groupA.Name, groupB.Name);
                Assert.True(groupA.Rules.Count == groupB.Rules.Count && groupA.Rules.Zip(groupB.Rules, (x, y) => TemplateMerge.RulesEqual(x, y)).All(same => same),
                    "Group " + groupA.Name + " has different rules in " + first + " and " + second + ".");
            }
            foreach (TargetType type in new[] { TargetType.PTV, TargetType.CTV, TargetType.GTV })
            {
                Assert.Equal(a.GetTargetObjectives(type), b.GetTargetObjectives(type));
            }
            // Combined in either order, every fixture ID lands in the same group and no two groups claim one ID.
            List<string> ids = ReadFixture().Ids.ToList();
            List<MappingGroup> forward = a.Groups.Concat(b.Groups.Where(g => !a.Groups.Any(x => x.Name == g.Name))).ToList();
            List<MappingGroup> backward = b.Groups.Concat(a.Groups.Where(g => !b.Groups.Any(x => x.Name == g.Name))).ToList();
            MembershipResult one = GroupMembership.Resolve(CohortOf(ids), forward.Select(g => g.ToStructureGroup()));
            MembershipResult two = GroupMembership.Resolve(CohortOf(ids), backward.Select(g => g.ToStructureGroup()));
            Assert.Empty(one.Overlaps);
            Assert.Empty(two.Overlaps);
            Assert.Equal(OwnerById(one).OrderBy(kv => kv.Key, StringComparer.OrdinalIgnoreCase), OwnerById(two).OrderBy(kv => kv.Key, StringComparer.OrdinalIgnoreCase));
        }
    }

    /// <summary>
    /// Local tuning report: runs only when the environment variable <c>DVHMETRICS_ID_LIST</c> names a text file with one
    /// structure ID per line (the clinic's distinct ID list, kept outside the repository). Prints, per shipped template, the
    /// number of IDs each group owns after <see cref="GroupMembership.Resolve"/>, the overlaps within the template, and the
    /// most common unmatched IDs that contain an organ word. Set <c>DVHMETRICS_ID_REPORT</c> to also write the report to a
    /// file.
    /// <para>WARNING: LOCAL USE ONLY. The report prints clinic structure IDs (the unmatched-ID list quotes them). Never set
    /// <c>DVHMETRICS_ID_LIST</c> in CI or on a shared build agent, never keep the test output or report file (write it to a
    /// scratch folder and delete it), and never commit either. Without the variable the test is skipped.</para>
    /// </summary>
    public class ShippedTemplatesClinicListReport
    {
        private const string ListVariable = "DVHMETRICS_ID_LIST";
        private const string ReportVariable = "DVHMETRICS_ID_REPORT";

        private static readonly string[] OrganWords =
        {
            "lung", "heart", "cord", "esop", "parot", "kidn", "renal", "liver", "bowel", "rect", "blad", "femur", "femoral",
            "brain", "stem", "chiasm", "optic", "cochl", "lens", "retin", "hippo", "mandib", "laryn", "constric", "oral", "lip",
            "thyro", "breast", "stomach", "duoden", "spleen", "trach", "bronch", "plex", "cauda", "sacral", "thecal", "ureth",
            "bulb", "marrow", "ilium", "iliac", "pelvi", "genital", "cortex", "hilum", "orbit", "skin", "chest", "rib", "vessel",
            "gall", "bile", "glott", "submand", "pericard", "canal", "external", "body", "colon", "pharyn",
        };

        private readonly Xunit.Abstractions.ITestOutputHelper output;

        /// <summary>Creates the test with xUnit's output sink.</summary>
        public ShippedTemplatesClinicListReport(Xunit.Abstractions.ITestOutputHelper output)
        {
            this.output = output;
        }

        /// <summary>A fact that is skipped unless <c>DVHMETRICS_ID_LIST</c> is set.</summary>
        public sealed class ClinicListFactAttribute : FactAttribute
        {
            /// <summary>Sets <see cref="FactAttribute.Skip"/> when the variable is unset.</summary>
            public ClinicListFactAttribute()
            {
                if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(ListVariable)))
                {
                    Skip = "Local only, never in CI: prints clinic structure IDs; do not keep its output. Set " + ListVariable
                        + " to a local structure-ID list to print per-group match counts.";
                }
            }
        }

        [ClinicListFact]
        public void LocalOnly_NeverInCI_PrintsClinicIds_ClinicIdList_PerTemplateGroupMatchCounts()
        {
            string path = Environment.GetEnvironmentVariable(ListVariable);
            Assert.True(File.Exists(path), ListVariable + " does not name a file: " + path);
            List<string> ids = File.ReadLines(path, Encoding.UTF8).Select(l => l.Trim()).Where(l => l.Length > 0)
                .Distinct(StringComparer.OrdinalIgnoreCase).ToList();
            var cohort = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
            foreach (string id in ids)
            {
                cohort[id] = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "P" };
            }
            string folder = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Templates");
            var invariant = System.Globalization.CultureInfo.InvariantCulture;
            var report = new StringBuilder();
            report.AppendLine(ids.Count.ToString("N0", invariant) + " distinct IDs");
            var grouped = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (string file in Directory.GetFiles(folder, "*.json").OrderBy(f => f, StringComparer.OrdinalIgnoreCase))
            {
                MappingParseResult parsed = MappingFile.Parse(File.ReadAllText(file, Encoding.UTF8));
                Assert.True(parsed.Success, file + ": " + parsed.Error);
                MembershipResult result = GroupMembership.Resolve(cohort, parsed.File.Groups.Select(g => g.ToStructureGroup()));
                foreach (ResolvedGroup g in result.Groups)
                {
                    grouped.UnionWith(g.Members);
                }
                report.AppendLine(Path.GetFileNameWithoutExtension(file) + ": " + result.Groups.Sum(g => g.Members.Count).ToString("N0", invariant)
                    + " IDs in groups, " + result.Overlaps.Count + " overlaps; "
                    + string.Join(", ", result.Groups.Select(g => g.Group.Name + " " + g.Members.Count)));
            }
            report.AppendLine(grouped.Count.ToString("N0", invariant) + " IDs are in a group of at least one template.");
            report.AppendLine("Most common unmatched IDs with an organ word (letters-only form, count, examples):");
            var unmatched = ids.Where(id => !grouped.Contains(id))
                .Where(id => OrganWords.Any(w => id.IndexOf(w, StringComparison.OrdinalIgnoreCase) >= 0))
                .GroupBy(id => new string(id.ToLowerInvariant().Where(c => c >= 'a' && c <= 'z').ToArray()))
                .OrderByDescending(g => g.Count()).ThenBy(g => g.Key, StringComparer.Ordinal).Take(100);
            foreach (var cluster in unmatched)
            {
                report.AppendLine("  " + cluster.Count() + " " + cluster.Key + ": " + string.Join(" | ", cluster.Take(3)));
            }
            output.WriteLine(report.ToString());
            string reportPath = Environment.GetEnvironmentVariable(ReportVariable);
            if (!string.IsNullOrWhiteSpace(reportPath))
            {
                File.WriteAllText(reportPath, report.ToString(), Encoding.UTF8);
            }
        }
    }
}
