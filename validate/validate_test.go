package validate

import (
	"strings"
	"testing"

	sipmeshapiv1 "github.com/rromenskyi/sipmesh-common/gen/go/sipmesh/api/v1"
)

// TestOperatorConfig_EmptyConfigOK — empty config produces zero
// diagnostics. Establishes the baseline "valid means empty slice"
// contract callers rely on.
func TestOperatorConfig_EmptyConfigOK(t *testing.T) {
	if diags := OperatorConfig(&sipmeshapiv1.OperatorConfig{}); len(diags) != 0 {
		t.Errorf("empty config emitted %d diagnostics, want 0:\n%v", len(diags), diags)
	}
}

// TestOperatorConfig_CatchesEmptyPipelineSteps — primary positive
// shape from the engine's TestValidateOperatorConfig coverage.
func TestOperatorConfig_CatchesEmptyPipelineSteps(t *testing.T) {
	cfg := &sipmeshapiv1.OperatorConfig{
		Pipelines: []*sipmeshapiv1.Pipeline{
			{Name: "broken"}, // no steps
		},
	}
	diags := OperatorConfig(cfg)
	if len(diags) == 0 {
		t.Fatal("expected diagnostics for pipeline with no steps")
	}
	var found bool
	for _, d := range diags {
		if strings.Contains(d.GetMessage(), "has no steps") {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("expected 'has no steps' diag, got:\n%+v", diags)
	}
}

// TestOperatorConfig_AcceptsValidReceptionistShape — the canonical
// happy path: routes, trunks, pipeline with whisper + on_peer + branch
// + custom-field matcher + dial caller_id. This is the receptionist
// demo (PRs #403/404/405/406/407) shape — emits zero diagnostics.
func TestOperatorConfig_AcceptsValidReceptionistShape(t *testing.T) {
	cfg := &sipmeshapiv1.OperatorConfig{
		Trunks: []*sipmeshapiv1.Trunk{
			{
				Id:   "telco-out",
				Kind: sipmeshapiv1.Trunk_KIND_REGISTER_OUTBOUND,
				// sip.example.com / generic user — placeholders only.
				// Real test stands wire their own trunk/host/user
				// through the seed endpoint or import.
				Host: "sip.example.com",
				User: "operator-test",
			},
		},
		Pipelines: []*sipmeshapiv1.Pipeline{
			{
				Name: "receptionist",
				Steps: []*sipmeshapiv1.PipelineStep{
					{Say: &sipmeshapiv1.SayStep{
						TextByLanguage: map[string]string{"en": "Hello"},
					}},
					{Converse: &sipmeshapiv1.ConverseStep{
						SystemByLanguage:       map[string]string{"en": "You are X."},
						FallbackTextByLanguage: map[string]string{"en": "Sorry?"},
					}},
					{Hold: &sipmeshapiv1.HoldStep{Mode: sipmeshapiv1.HoldStep_MODE_MOH}},
					{Branch: &sipmeshapiv1.BranchStep{
						Cases: []*sipmeshapiv1.BranchCase{
							{
								// NANP fictional range (+1 555 555 01xx) keeps
								// the test fixture obviously non-routable.
								When: map[string]string{"custom.route": "marketing"},
								Steps: []*sipmeshapiv1.PipelineStep{
									{Dial: &sipmeshapiv1.DialStep{
										Trunk:  "telco-out",
										Callee: "+15555550101",
										CallerId: &sipmeshapiv1.CallerID{
											User: "+15555550100",
										},
									}},
								},
							},
						},
						DefaultSteps: []*sipmeshapiv1.PipelineStep{
							{Dial: &sipmeshapiv1.DialStep{
								Trunk:  "telco-out",
								Callee: "+15555550102",
								CallerId: &sipmeshapiv1.CallerID{
									User: "+15555550100",
								},
							}},
						},
					}},
					{OnPeer: &sipmeshapiv1.OnPeerStep{
						Steps: []*sipmeshapiv1.PipelineStep{
							{Whisper: &sipmeshapiv1.WhisperStep{
								TextByLanguage: map[string]string{"en": "Call from caller"},
							}},
						},
					}},
					{Unhold: &sipmeshapiv1.UnholdStep{}},
					{Branch: &sipmeshapiv1.BranchStep{
						Cases: []*sipmeshapiv1.BranchCase{
							{
								When: map[string]string{"custom.last_whisper_outcome": "accept"},
								Steps: []*sipmeshapiv1.PipelineStep{
									{Bridge: &sipmeshapiv1.BridgeStep{}},
								},
							},
						},
						DefaultSteps: []*sipmeshapiv1.PipelineStep{
							{Hangup: &sipmeshapiv1.HangupStep{Reason: "voicemail"}},
						},
					}},
					{Hangup: &sipmeshapiv1.HangupStep{Reason: "done"}},
				},
			},
		},
	}
	diags := OperatorConfig(cfg)
	if len(diags) != 0 {
		for i, d := range diags {
			t.Errorf("[%d] %s @ %s", i, d.GetMessage(), d.GetFieldPath())
		}
	}
}

// TestOperatorConfig_CatchesUnknownStepKind — protective check
// for the validator's discriminator coverage. An empty PipelineStep
// envelope (no inner kind set) must error, otherwise the silent-drop
// failure mode operators tripped on with whisper/on_peer comes back.
func TestOperatorConfig_CatchesUnknownStepKind(t *testing.T) {
	cfg := &sipmeshapiv1.OperatorConfig{
		Pipelines: []*sipmeshapiv1.Pipeline{
			{
				Name: "broken",
				Steps: []*sipmeshapiv1.PipelineStep{
					{}, // no inner kind
				},
			},
		},
	}
	diags := OperatorConfig(cfg)
	var found bool
	for _, d := range diags {
		if strings.Contains(d.GetMessage(), "no inner kind set") {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("expected 'no inner kind set' diag, got:\n%+v", diags)
	}
}

// TestOperatorConfig_BranchCaseCustomFieldAccepted — the `custom.<field>`
// branch predicate prefix (sipmesh#405) is the operator-facing
// encoding for matching CallState.CustomFields[<field>]. Validator
// must accept the prefixed key without flagging it as a typo.
func TestOperatorConfig_BranchCaseCustomFieldAccepted(t *testing.T) {
	cfg := &sipmeshapiv1.OperatorConfig{
		Pipelines: []*sipmeshapiv1.Pipeline{
			{
				Name: "ok",
				Steps: []*sipmeshapiv1.PipelineStep{
					{Branch: &sipmeshapiv1.BranchStep{
						Cases: []*sipmeshapiv1.BranchCase{
							{
								When: map[string]string{"custom.last_whisper_outcome": "accept"},
								Steps: []*sipmeshapiv1.PipelineStep{
									{Hangup: &sipmeshapiv1.HangupStep{}},
								},
							},
						},
					}},
				},
			},
		},
	}
	for _, d := range OperatorConfig(cfg) {
		if strings.Contains(d.GetMessage(), "unknown predicate \"custom.last_whisper_outcome\"") {
			t.Errorf("custom.<field> predicate flagged as unknown: %s", d.GetMessage())
		}
	}
}

// TestOperatorConfig_DialTrunkPlusCalleeAccepted — `trunk` + `callee`
// is a legitimate pair (sipmesh#406). Only operator_group_trunk is
// mutually exclusive with the other two.
func TestOperatorConfig_DialTrunkPlusCalleeAccepted(t *testing.T) {
	cfg := &sipmeshapiv1.OperatorConfig{
		Trunks: []*sipmeshapiv1.Trunk{
			{Id: "z", Kind: sipmeshapiv1.Trunk_KIND_REGISTER_OUTBOUND, Host: "h", User: "u"},
		},
		Pipelines: []*sipmeshapiv1.Pipeline{
			{
				Name: "p",
				Steps: []*sipmeshapiv1.PipelineStep{
					{Dial: &sipmeshapiv1.DialStep{Trunk: "z", Callee: "+12025550100"}},
				},
			},
		},
	}
	for _, d := range OperatorConfig(cfg) {
		if strings.Contains(d.GetMessage(), "multiple targets") ||
			strings.Contains(d.GetMessage(), "no target") {
			t.Errorf("trunk+callee must be accepted: %s @ %s", d.GetMessage(), d.GetFieldPath())
		}
	}
}

// TestOperatorConfig_WaitForGreeting — the step body is all-optional
// (zero = engine default), so only a result_field that can't be
// addressed as `custom.<key>` / `${custom.<key>}` is rejected.
func TestOperatorConfig_WaitForGreeting(t *testing.T) {
	cases := []struct {
		name    string
		step    *sipmeshapiv1.WaitForGreetingStep
		wantErr string // substring of the expected diagnostic; "" = valid
	}{
		{name: "empty body uses defaults", step: &sipmeshapiv1.WaitForGreetingStep{}},
		{name: "fully specified", step: &sipmeshapiv1.WaitForGreetingStep{
			MinSpeechMs:       150,
			EndpointSilenceMs: 600,
			NoSpeechTimeoutMs: 2500,
			MaxGreetingMs:     4000,
			ResultField:       "greeting_v2",
		}},
		{name: "result_field with a space", step: &sipmeshapiv1.WaitForGreetingStep{ResultField: "greeting outcome"}, wantErr: "wait_for_greeting step result_field"},
		{name: "result_field with a dot", step: &sipmeshapiv1.WaitForGreetingStep{ResultField: "custom.greeting"}, wantErr: "wait_for_greeting step result_field"},
		{name: "result_field starting with a digit", step: &sipmeshapiv1.WaitForGreetingStep{ResultField: "1st"}, wantErr: "wait_for_greeting step result_field"},
		{name: "result_field with a template brace", step: &sipmeshapiv1.WaitForGreetingStep{ResultField: "x}"}, wantErr: "wait_for_greeting step result_field"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &sipmeshapiv1.OperatorConfig{
				Pipelines: []*sipmeshapiv1.Pipeline{{
					Name: "outbound",
					Steps: []*sipmeshapiv1.PipelineStep{
						{WaitForGreeting: tc.step},
						{Hangup: &sipmeshapiv1.HangupStep{}},
					},
				}},
			}
			diags := OperatorConfig(cfg)
			if tc.wantErr == "" {
				for _, d := range diags {
					t.Errorf("unexpected diag: %s @ %s", d.GetMessage(), d.GetFieldPath())
				}
				return
			}
			var found bool
			for _, d := range diags {
				if strings.Contains(d.GetMessage(), tc.wantErr) {
					found = true
					if d.GetFieldPath() != "/pipelines/0/steps/0/wait_for_greeting/result_field" {
						t.Errorf("field path = %q", d.GetFieldPath())
					}
				}
			}
			if !found {
				t.Errorf("expected %q diag, got:\n%+v", tc.wantErr, diags)
			}
		})
	}
}

// TestOperatorConfig_PlayFileText — text/language are optional
// metadata (the words a rendered clip speaks, logged as a bot turn),
// so every combination is valid: neither, both, and text without a
// language.
func TestOperatorConfig_PlayFileText(t *testing.T) {
	cases := []struct {
		name string
		step *sipmeshapiv1.PlayFileStep
	}{
		{name: "no text, no language", step: &sipmeshapiv1.PlayFileStep{Path: "greetings/closed.wav"}},
		{name: "text and language", step: &sipmeshapiv1.PlayFileStep{Path: "greetings/closed.wav", Text: "We are closed today.", Language: "en-US"}},
		{name: "text without language", step: &sipmeshapiv1.PlayFileStep{Path: "greetings/closed.wav", Text: "We are closed today."}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &sipmeshapiv1.OperatorConfig{
				Pipelines: []*sipmeshapiv1.Pipeline{{
					Name: "closed",
					Steps: []*sipmeshapiv1.PipelineStep{
						{PlayFile: tc.step},
						{Hangup: &sipmeshapiv1.HangupStep{}},
					},
				}},
			}
			for _, d := range OperatorConfig(cfg) {
				t.Errorf("unexpected diag: %s @ %s", d.GetMessage(), d.GetFieldPath())
			}
		})
	}
}

// TestOperatorConfig_NoKindMessageNamesWaitForGreeting — the "exactly
// one of" list is what authors read when a step lost its kind; a new
// kind missing from it reads as unsupported.
func TestOperatorConfig_NoKindMessageNamesWaitForGreeting(t *testing.T) {
	cfg := &sipmeshapiv1.OperatorConfig{
		Pipelines: []*sipmeshapiv1.Pipeline{{
			Name:  "broken",
			Steps: []*sipmeshapiv1.PipelineStep{{}},
		}},
	}
	for _, d := range OperatorConfig(cfg) {
		if strings.Contains(d.GetMessage(), "no inner kind set") {
			if !strings.Contains(d.GetMessage(), "/wait_for_greeting") {
				t.Errorf("no-kind message does not name wait_for_greeting: %s", d.GetMessage())
			}
			return
		}
	}
	t.Error("expected 'no inner kind set' diag")
}

// TestOperatorConfig_WaitForGreetingCountsAsAKind — paired with
// another kind, wait_for_greeting is named in the "multiple inner
// kinds" diagnostic.
func TestOperatorConfig_WaitForGreetingCountsAsAKind(t *testing.T) {
	cfg := &sipmeshapiv1.OperatorConfig{
		Pipelines: []*sipmeshapiv1.Pipeline{{
			Name: "p",
			Steps: []*sipmeshapiv1.PipelineStep{
				{WaitForGreeting: &sipmeshapiv1.WaitForGreetingStep{}, Hangup: &sipmeshapiv1.HangupStep{}},
			},
		}},
	}
	var found bool
	for _, d := range OperatorConfig(cfg) {
		if strings.Contains(d.GetMessage(), "multiple inner kinds set") &&
			strings.Contains(d.GetMessage(), "wait_for_greeting") {
			found = true
		}
	}
	if !found {
		t.Errorf("expected multiple-kinds diag naming wait_for_greeting, got:\n%+v", OperatorConfig(cfg))
	}
}

// TestOperatorConfig_TrunkNationalFormat — the carrier number format
// is optional (absent or empty country_code = no conversion); when set
// it must be digits only, the country code must not start with 0, and
// the two prefixes must differ so "starts with international prefix"
// and "starts with national prefix" stay distinguishable.
func TestOperatorConfig_TrunkNationalFormat(t *testing.T) {
	cases := []struct {
		name      string
		nf        *sipmeshapiv1.NationalFormat
		wantErr   string // substring of the expected diagnostic; "" = valid
		wantField string // JSON-pointer suffix under /trunks/0/national_format
	}{
		{name: "absent"},
		{name: "empty country code means no conversion", nf: &sipmeshapiv1.NationalFormat{NationalPrefix: "0", InternationalPrefix: "0"}},
		{name: "ukraine 380/0/00", nf: &sipmeshapiv1.NationalFormat{CountryCode: "380", NationalPrefix: "0", InternationalPrefix: "00"}},
		{name: "no international prefix", nf: &sipmeshapiv1.NationalFormat{CountryCode: "44", NationalPrefix: "0"}},
		{name: "non-digit country code", nf: &sipmeshapiv1.NationalFormat{CountryCode: "38a", NationalPrefix: "0"}, wantErr: "national_format.country_code must be 1-3 digits and must not start with 0", wantField: "country_code"},
		{name: "country code with a leading zero", nf: &sipmeshapiv1.NationalFormat{CountryCode: "038", NationalPrefix: "0"}, wantErr: "national_format.country_code must be 1-3 digits and must not start with 0", wantField: "country_code"},
		{name: "4-digit country code", nf: &sipmeshapiv1.NationalFormat{CountryCode: "3801", NationalPrefix: "0"}, wantErr: "national_format.country_code must be 1-3 digits and must not start with 0", wantField: "country_code"},
		{name: "4-digit national prefix", nf: &sipmeshapiv1.NationalFormat{CountryCode: "380", NationalPrefix: "0000"}, wantErr: "national_format.national_prefix must be 0-3 digits", wantField: "national_prefix"},
		{name: "non-digit international prefix", nf: &sipmeshapiv1.NationalFormat{CountryCode: "380", NationalPrefix: "0", InternationalPrefix: "+"}, wantErr: "national_format.international_prefix must be 0-3 digits", wantField: "international_prefix"},
		{name: "identical prefixes", nf: &sipmeshapiv1.NationalFormat{CountryCode: "380", NationalPrefix: "0", InternationalPrefix: "0"}, wantErr: "national_format.national_prefix and international_prefix must differ", wantField: "international_prefix"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &sipmeshapiv1.OperatorConfig{
				Trunks: []*sipmeshapiv1.Trunk{{
					Id:             "ua-carrier",
					Kind:           sipmeshapiv1.Trunk_KIND_PEER,
					AllowedIps:     []string{"192.0.2.10"},
					NationalFormat: tc.nf,
				}},
			}
			diags := OperatorConfig(cfg)
			if tc.wantErr == "" {
				for _, d := range diags {
					t.Errorf("unexpected diag: %s @ %s", d.GetMessage(), d.GetFieldPath())
				}
				return
			}
			var found bool
			for _, d := range diags {
				if strings.Contains(d.GetMessage(), tc.wantErr) {
					found = true
					if want := "/trunks/0/national_format/" + tc.wantField; d.GetFieldPath() != want {
						t.Errorf("field path = %q, want %q", d.GetFieldPath(), want)
					}
				}
			}
			if !found {
				t.Errorf("expected %q diag, got:\n%+v", tc.wantErr, diags)
			}
		})
	}
}

// TestOperatorConfig_DialOperatorUsers — a dial step may narrow the
// operator fan-out to chosen users of the trunk. The list only makes
// sense next to operator_group_trunk, and each entry is non-empty and
// unique.
func TestOperatorConfig_DialOperatorUsers(t *testing.T) {
	cases := []struct {
		name     string
		dial     *sipmeshapiv1.DialStep
		wantErr  string // substring of the expected diagnostic; "" = valid
		wantPath string // JSON-pointer suffix under the dial step
	}{
		{
			name:     "list without a group target",
			dial:     &sipmeshapiv1.DialStep{Callee: "+12025550100", OperatorUsers: []string{"101"}},
			wantErr:  "operator_users requires operator_group_trunk",
			wantPath: "/operator_users",
		},
		{
			name:     "empty entry",
			dial:     &sipmeshapiv1.DialStep{OperatorGroupTrunk: "phones", OperatorUsers: []string{"101", ""}},
			wantErr:  "operator_users entry is empty",
			wantPath: "/operator_users/1",
		},
		{
			name:     "duplicate entry",
			dial:     &sipmeshapiv1.DialStep{OperatorGroupTrunk: "phones", OperatorUsers: []string{"101", "102", "101"}},
			wantErr:  "duplicate operator_users entry 101 (also at 0)",
			wantPath: "/operator_users/2",
		},
		{
			name: "no list rings everyone on the trunk",
			dial: &sipmeshapiv1.DialStep{OperatorGroupTrunk: "phones"},
		},
		{
			name: "chosen users",
			dial: &sipmeshapiv1.DialStep{OperatorGroupTrunk: "phones", OperatorUsers: []string{"101", "102"}},
		},
		{
			// One disabled softphone must not get the whole config rejected.
			name: "user the trunk does not know",
			dial: &sipmeshapiv1.DialStep{OperatorGroupTrunk: "phones", OperatorUsers: []string{"101", "999"}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The same step at the top level and nested in a branch: a list
			// that is wrong in one place is wrong in the other.
			steps := []*sipmeshapiv1.PipelineStep{
				{Dial: tc.dial},
				{Branch: &sipmeshapiv1.BranchStep{DefaultSteps: []*sipmeshapiv1.PipelineStep{{Dial: tc.dial}}}},
			}
			diags := OperatorConfig(&sipmeshapiv1.OperatorConfig{
				Trunks: []*sipmeshapiv1.Trunk{{
					Id:    "phones",
					Kind:  sipmeshapiv1.Trunk_KIND_REGISTER_INBOUND,
					Realm: "phones.example.com",
					InboundAuth: &sipmeshapiv1.InboundAuth{
						Kind: sipmeshapiv1.InboundAuth_KIND_YAML,
						Users: []*sipmeshapiv1.InboundAuthUser{
							{User: "101", Password: "x"},
							{User: "102", Password: "x"},
						},
					},
				}},
				Pipelines: []*sipmeshapiv1.Pipeline{{Name: "p", Steps: steps}},
			})
			var got []string
			for _, d := range diags {
				got = append(got, d.GetFieldPath()+": "+d.GetMessage())
			}
			if tc.wantErr == "" {
				if len(got) != 0 {
					t.Errorf("want no diagnostics, got:\n%s", strings.Join(got, "\n"))
				}
				return
			}
			for _, step := range []string{"/pipelines/0/steps/0/dial", "/pipelines/0/steps/1/branch/default_steps/0/dial"} {
				var found bool
				for _, d := range diags {
					if d.GetFieldPath() == step+tc.wantPath && strings.Contains(d.GetMessage(), tc.wantErr) {
						found = true
					}
				}
				if !found {
					t.Errorf("want %q at %s, got:\n%s", tc.wantErr, step+tc.wantPath, strings.Join(got, "\n"))
				}
			}
		})
	}
}
