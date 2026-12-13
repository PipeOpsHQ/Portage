/*
Copyright 2026 PipeOps and the Portage Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package clusterobjects

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func configMapItem(name, value string) Item {
	return Item{
		GVR:        schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
		Namespaced: true,
		Obj: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata":   map[string]any{"name": name, "namespace": "ns"},
			"data":       map[string]any{"k": value},
		}},
	}
}

func TestDigestStableAcrossIdenticalPasses(t *testing.T) {
	a, err := Digest([]Item{configMapItem("app", "v1")})
	if err != nil {
		t.Fatal(err)
	}
	b, err := Digest([]Item{configMapItem("app", "v1")})
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("expected identical digest for identical items, got %q vs %q", a, b)
	}
}

func TestDigestChangesWithContent(t *testing.T) {
	a, err := Digest([]Item{configMapItem("app", "v1")})
	if err != nil {
		t.Fatal(err)
	}
	b, err := Digest([]Item{configMapItem("app", "v2")})
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("expected digest to change when object content changes")
	}
}

func TestDigestChangesWithObjectCount(t *testing.T) {
	a, err := Digest([]Item{configMapItem("app", "v1")})
	if err != nil {
		t.Fatal(err)
	}
	b, err := Digest([]Item{configMapItem("app", "v1"), configMapItem("other", "v1")})
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("expected digest to change when an object is added")
	}
}
