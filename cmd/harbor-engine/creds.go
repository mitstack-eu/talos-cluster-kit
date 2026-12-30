package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/openbao/openbao/sdk/v2/framework"
	"github.com/openbao/openbao/sdk/v2/logical"
)

const (
	// robotSecretType is how OpenBao finds the engine's revoke for a lease, those an earlier release's engine opened
	// included.
	robotSecretType = "harbor_robot"
	noAccount       = "the engine holds no Harbor account"
)

func (b *backend) credsPath() *framework.Path {
	return &framework.Path{
		Pattern: "creds/(?P<name>" + harborName + ")",
		Fields:  map[string]*framework.FieldSchema{"name": {Type: framework.TypeString, Description: "The role to log in as."}},
		Operations: map[logical.Operation]framework.OperationHandler{
			// A standby cannot store the lease, so a login it served itself would leave a robot no lease ends.
			logical.ReadOperation: &framework.PathOperation{Callback: b.logIn, ForwardPerformanceStandby: true},
		},
		HelpSynopsis: "Makes a robot account in the role's project and answers its name and secret under a lease.",
	}
}

func (b *backend) robotSecret() *framework.Secret {
	return &framework.Secret{
		Type: robotSecretType,
		Fields: map[string]*framework.FieldSchema{
			"name":   {Type: framework.TypeString, Description: "The robot account's name."},
			"secret": {Type: framework.TypeString, Description: "The robot account's secret."},
		},
		Revoke: b.revoke,
	}
}

func (b *backend) logIn(ctx context.Context, request *logical.Request, data *framework.FieldData) (*logical.Response, error) {
	name := data.Get("name").(string)
	as, err := load[role](ctx, request.Storage, roleKeys+name)
	if err != nil {
		return nil, err
	}
	if as == nil {
		return logical.ErrorResponse("the engine holds no role %s", name), nil
	}
	held, err := load[harborAccount](ctx, request.Storage, accountKey)
	if err != nil {
		return nil, err
	}
	if held == nil {
		return logical.ErrorResponse(noAccount), nil
	}
	suffix := make([]byte, 8)
	if _, err := rand.Read(suffix); err != nil {
		return nil, fmt.Errorf("naming the robot: %w", err)
	}
	made, err := b.harbor.createRobot(ctx, *held, "openbao-"+name+"-"+hex.EncodeToString(suffix), as.Project, as.Push)
	if err != nil {
		return nil, err
	}
	login := b.Secret(robotSecretType).Response(map[string]any{"name": made.Name, "secret": made.Secret}, map[string]any{"id": made.ID})
	login.Secret.TTL, login.Secret.MaxTTL = as.TTL, as.MaxTTL
	return login, nil
}

// revoke answers whatever left the robot standing as an error, since OpenBao tries again only after one.
func (b *backend) revoke(ctx context.Context, request *logical.Request, _ *framework.FieldData) (*logical.Response, error) {
	// OpenBao hands the lease's numbers over as floats, which encoded again are whole numbers and never 1e+06.
	var id int64
	encoded, err := json.Marshal(request.Secret.InternalData["id"])
	if err != nil || json.Unmarshal(encoded, &id) != nil || id <= 0 {
		return nil, errors.New("the lease names no Harbor robot by its id")
	}
	held, err := load[harborAccount](ctx, request.Storage, accountKey)
	if err != nil {
		return nil, err
	}
	if held == nil {
		return nil, fmt.Errorf("%s to delete the robot %d with", noAccount, id)
	}
	return nil, b.harbor.deleteRobot(ctx, *held, id)
}
