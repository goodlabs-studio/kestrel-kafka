// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Row C252 (#525, S10): the catalogue is one vocabulary, descriptors and instantiation. ListScenarios and DescribeScenario were
// removed with no shim. The Java suite implements the same id.
func TestC252_theCatalogueIsOneVocabularyOfDescriptorsAndInstantiationAndTheTwoSupersededCallsNoLongerExistSoAnOldShapedCallIsNeverAnsweredByAnotherMeaning(t *testing.T) {
	f := newFixture(t)
	for _, gone := range []string{"ListScenarios", "DescribeScenario"} {
		err := f.h.conn.Invoke(f.h.principal(), "/kestrel.remote.v1.Catalogue/"+gone, &emptypb.Empty{}, &emptypb.Empty{})
		if status.Code(err) != codes.Unimplemented {
			t.Fatalf("%s no longer exists on this host: %v", gone, err)
		}
	}
	// The feature of the removed calls is not offered; the two surviving calls are the whole catalogue.
	features := f.hostFeatures(t)
	if slices.Contains(features, "scenario.catalogue.v1") {
		t.Fatalf("the feature of the removed calls is no longer offered: %v", features)
	}
	for _, kept := range []string{"scenario.catalogue.descriptors.v1", "scenario.catalogue.instantiate.v1"} {
		if !slices.Contains(features, kept) {
			t.Fatalf("%s is still offered: %v", kept, features)
		}
	}
	catalogue := remotev1.NewCatalogueClient(f.h.conn)
	listed, err := catalogue.ListScenarioDescriptors(f.h.principal(), &remotev1.ListScenarioDescriptorsRequest{RequiredFeatures: withContract(nil)})
	if err != nil || len(listed.GetDescriptors()) == 0 {
		t.Fatalf("the descriptors name every registered exact revision: %v %v", listed, err)
	}
	for _, descriptor := range listed.GetDescriptors() {
		instance, err := catalogue.InstantiateScenario(f.h.principal(), &remotev1.InstantiateScenarioRequest{
			Id: descriptor.GetId(), Revision: descriptor.GetRevision(), RequiredFeatures: features})
		if err != nil {
			t.Fatalf("every listed revision instantiates with its defaults: %s@%s: %v", descriptor.GetId(), descriptor.GetRevision(), err)
		}
		if instance.GetId() != descriptor.GetId() || instance.GetRevision() != descriptor.GetRevision() || instance.GetDefinitionDigest() == "" {
			t.Fatalf("the instance is the exact revision the descriptor names, with its digest: %v", instance)
		}
	}
}
