# The gateway test's policy, loaded into a real Open Policy Agent. It decides from the fields
# the README's "What the policy gateway is asked" names and from nothing else, so a field that
# moved fails the test. The rules the cluster runs are lares's.
package lares.policy

import rego.v1

call := input.attributes.metadataContext.filterMetadata.call

person := input.attributes.metadataContext.filterMetadata.person.handle

tool := input.parsed_body.params.name

arguments := input.parsed_body.params.arguments

default allowed := false

# Reading passes, and so does a use case's own memory.
allowed if call.kind in {"read", "memory"}

# A request needs a person behind it and a value in range.
allowed if {
	call.kind == "request"
	person
	not out_of_range
}

out_of_range if arguments.value > 100

# A write needs a person behind it and, where it carries a value, one in range.
allowed if {
	call.kind == "write"
	person
	not out_of_range
}

default reason := "no rule allows this call"

reason := sprintf("%s on %s: %v is out of range for %s", [tool, call.route, arguments.value, person]) if {
	out_of_range
}

decision := {"allowed": true} if allowed

# A refusal is the tool's answer, not an error: HTTP 200 and a result under the call's id.
decision := {
	"allowed": false,
	"http_status": 200,
	"headers": {"content-type": "application/json"},
	"body": json.marshal({
		"jsonrpc": "2.0",
		"id": input.parsed_body.id,
		"result": {
			"content": [{"type": "text", "text": json.marshal({"refused": reason})}],
			"structuredContent": {"refused": reason},
		},
	}),
} if {
	not allowed
}
