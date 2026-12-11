// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The evidence that the reference binding is not a recipe interpreter, besides that it serves different experiments the host selects
// (TestWorkflowBind_HostDrivenSession): none of the string literals of its source is the id of a catalogue entry, the name of a checkpoint
// of any plan, or a record value any plan writes or expects. What it cannot do, it does not register; what the experiment is, it is never told.
func TestReferenceBinding_NamesNoCatalogueEntryCheckpointOrRecordValue(t *testing.T) {
	s := connect(t)
	recipe := catalogueVocabulary(t, s)
	if len(recipe) < 100 {
		t.Fatalf("the vocabulary of the catalogue was read in full (%d words), or the scan proves nothing", len(recipe))
	}
	// The names of the kinds of action are the protocol's own closed vocabulary, which a binding must know to register what it performs; a recipe
	// that happens to call a checkpoint "open" does not make the word a recipe's.
	kinds := (&remotev1.ActorAction{}).ProtoReflect().Descriptor().Oneofs().ByName("kind").Fields()
	for i := 0; i < kinds.Len(); i++ {
		delete(recipe, string(kinds.Get(i).Name()))
	}
	literals := literalsOf(t, "../reference-binding")
	if len(literals) < 20 {
		t.Fatalf("the binding's source was read (%d literals), or the scan proves nothing", len(literals))
	}
	if shared := sharedWithRecipe(literals, recipe); len(shared) != 0 {
		t.Fatalf("the reference binding names what only a recipe knows: %v", shared)
	}
	// negative control: a source that did name a catalogue entry, a checkpoint and a record value would be caught by the very same scan
	for _, planted := range []string{idempotentProduce.id, "baseline", "retried"} {
		if len(sharedWithRecipe(append([]string{planted}, literals...), recipe)) == 0 {
			t.Fatalf("the scan does not see %q, so an empty answer above proves nothing", planted)
		}
	}
}

func sharedWithRecipe(literals []string, recipe map[string]bool) []string {
	var shared []string
	for _, literal := range literals {
		if recipe[literal] {
			shared = append(shared, literal)
		}
	}
	sort.Strings(shared)
	return shared
}

// catalogueVocabulary is every catalogue entry id, every checkpoint name of every plan, and every record value any plan writes or expects.
func catalogueVocabulary(t *testing.T, s *session) map[string]bool {
	t.Helper()
	features := s.features(t)
	catalogue := remotev1.NewCatalogueClient(s.conn)
	listed, err := catalogue.ListScenarioDescriptors(s.ctx, &remotev1.ListScenarioDescriptorsRequest{RequiredFeatures: []string{"scenario.catalogue.descriptors.v1"}})
	if err != nil {
		t.Fatalf("listing the catalogue: %v", err)
	}
	words := map[string]bool{}
	add := func(word string) {
		if word != "" {
			words[word] = true
		}
	}
	for _, descriptor := range listed.GetDescriptors() {
		add(descriptor.GetId())
		entry, err := catalogue.InstantiateScenario(s.ctx, &remotev1.InstantiateScenarioRequest{Id: descriptor.GetId(), Revision: descriptor.GetRevision(), RequiredFeatures: features})
		if err != nil {
			continue // an entry that needs an argument it has no default for has no definition to read here
		}
		definition := entry.GetDefinition()
		for _, step := range definition.GetSteps() {
			add(step.GetAwaitWorkloadCheckpoint().GetName())
			add(step.GetResumeWorkload().GetName())
		}
		plan := definition.GetWorkload().GetActorPlan()
		for _, checkpoint := range plan.GetInterventionCheckpoints() {
			add(checkpoint)
		}
		for _, action := range plan.GetActions() {
			add(action.GetCheckpoint().GetName())
			for _, record := range action.GetProduce().GetRecords() {
				add(record.GetValue())
			}
			for _, record := range action.GetQueueProduce().GetRecords() {
				add(record.GetValue())
			}
			for _, record := range action.GetReadback().GetRecords() {
				add(record.GetValue())
			}
		}
	}
	return words
}

// literalsOf is every string literal of the non-test Go sources of a directory.
func literalsOf(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("the binding's source: %v %v", files, err)
	}
	var out []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, source, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(parsed, func(node ast.Node) bool {
			if literal, ok := node.(*ast.BasicLit); ok && literal.Kind == token.STRING {
				if value, err := strconv.Unquote(literal.Value); err == nil && value != "" {
					out = append(out, value)
				}
			}
			return true
		})
	}
	return out
}
