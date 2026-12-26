package main

import "testing"



func TestGetOrCreateStream(t *testing.T){

	sm := NewStreamManager()

	labels := map[string]string{
    "service": "moolyai",
    "level":   "error",
    "component": "database",
}

	got := sm.GetOrCreateStream(labels)

	if got == nil {
		t.Fatalf("Did not pass")
	}

	if len(got.Labels) == 0 {
		t.Errorf("Empty labels")
	}

	if got.ID == ""{
		t.Errorf("Empty id did not pass")
	}

	
}