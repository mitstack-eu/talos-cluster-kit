package main

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"github.com/openbao/openbao/sdk/v2/framework"
	"github.com/openbao/openbao/sdk/v2/logical"
)

const (
	roleKeys = "role/"
	// harborName is the form Harbor takes for a project's and for a robot's name, and so for the role a robot is named by.
	harborName = `[a-z0-9]+(?:[._-][a-z0-9]+)*`
	// longestLease ends before the expiry Harbor puts on each robot, which only cleans up behind a lost lease.
	longestLease = 24 * time.Hour
)

var projectName = regexp.MustCompile(`^` + harborName + `$`)

// role is what one repository's logins may do, stored under the names every release of the engine reads.
type role struct {
	Project string        `json:"project"`
	Push    bool          `json:"push"`
	TTL     time.Duration `json:"ttl"`
	MaxTTL  time.Duration `json:"max_ttl"`
}

func (b *backend) rolesPath() *framework.Path {
	return &framework.Path{
		Pattern: "roles/(?P<name>" + harborName + ")",
		Fields: map[string]*framework.FieldSchema{
			"name":    {Type: framework.TypeString, Description: "The role's name."},
			"project": {Type: framework.TypeString, Description: "The Harbor project the role's logins pull from."},
			"push":    {Type: framework.TypeBool, Description: "Whether they push to it too."},
			"ttl":     {Type: framework.TypeDurationSecond, Description: "How long a login lasts."},
			"max_ttl": {Type: framework.TypeDurationSecond, Description: "The longest a login may last, 24 hours at most."},
		},
		Operations: map[logical.Operation]framework.OperationHandler{
			logical.UpdateOperation: &framework.PathOperation{Callback: b.writeRole},
			logical.DeleteOperation: &framework.PathOperation{Callback: b.deleteRole},
		},
		HelpSynopsis: "The project a login may use and how long it lasts.",
	}
}

func (b *backend) writeRole(ctx context.Context, request *logical.Request, data *framework.FieldData) (*logical.Response, error) {
	written := role{Project: data.Get("project").(string), Push: data.Get("push").(bool),
		TTL: seconds(data, "ttl"), MaxTTL: seconds(data, "max_ttl")}
	if err := written.validate(); err != nil {
		return logical.ErrorResponse(err.Error()), nil
	}
	return nil, save(ctx, request.Storage, roleKeys+data.Get("name").(string), written)
}

func (b *backend) deleteRole(ctx context.Context, request *logical.Request, data *framework.FieldData) (*logical.Response, error) {
	name := data.Get("name").(string)
	if err := request.Storage.Delete(ctx, roleKeys+name); err != nil {
		return nil, fmt.Errorf("deleting the role %s: %w", name, err)
	}
	return nil, nil
}

func (r role) validate() error {
	switch {
	case !projectName.MatchString(r.Project):
		return fmt.Errorf("the project %q is no Harbor project's name", r.Project)
	case r.TTL <= 0 || r.TTL > r.MaxTTL || r.MaxTTL > longestLease:
		return fmt.Errorf("a login lasts ttl %s and at most max_ttl %s, and needs 0 < ttl <= max_ttl <= %s", r.TTL, r.MaxTTL, longestLease)
	}
	return nil
}

func seconds(data *framework.FieldData, field string) time.Duration {
	return time.Duration(data.Get(field).(int)) * time.Second
}
