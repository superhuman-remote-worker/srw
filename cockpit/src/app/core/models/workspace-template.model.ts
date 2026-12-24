/** Slice A3: WorkspaceTemplate resources as the cockpit lists, authors and selects them.
 *  Shapes follow `src/shared/manifests/schema.json` and `manifest_store.resource_view`. */

export type WorkspaceBackend = 'sandbox' | 'vm' | 'virtual';
export type ScopeKind = 'Account' | 'Project' | 'Catalog';

export interface ResourceScope {
  kind: ScopeKind;
  name: string;
}

export const CATALOG_SHARED: ResourceScope = {kind: 'Catalog', name: 'shared'};
export const ACCOUNT_ME: ResourceScope = {kind: 'Account', name: 'me'};

export interface WorkspaceStep {
  command: string[];
}

export interface WorkspaceTemplateSpec {
  backend: WorkspaceBackend;
  resources?: {
    cpu?: number;
    memory?: string;
    storage?: string;
    requests?: {cpu?: number; memory?: string};
  };
  environment?: {
    image: string;
    pullPolicy?: 'IfNotPresent' | 'Always' | 'Never';
    prepare?: WorkspaceStep[];
    cache?: 'Reuse' | 'Rebuild';
  };
  initialize?: WorkspaceStep[];
  retention?: 'Delete' | 'Retain';
  network?: {profileRef: Record<string, unknown>};
}

/** Any stored resource as `/api/manifests/apply` takes it. */
export interface ResourceDocument {
  apiVersion: 'srw/v1alpha1';
  kind: string;
  metadata: {
    name: string;
    scope: ResourceScope;
    labels?: Record<string, string>;
    annotations?: Record<string, string>;
    tags?: string[];
  };
  spec: object;
}

export interface WorkspaceTemplateDocument extends ResourceDocument {
  kind: 'WorkspaceTemplate';
  spec: WorkspaceTemplateSpec;
}

/** One row of `GET /api/resources` and `GET /api/resources/{uid}`. */
export interface ResourceItem<Doc extends ResourceDocument = ResourceDocument> {
  resource: Doc;
  uid: string;
  resourceVersion: number;
  revision?: string;
  activeRevision?: string | null;
  installationManaged: boolean;
  /** The row this resource is (a voice's expert id, a project's id). */
  linkedId?: string | null;
  /** The Project resource that owns it: it is changed there. */
  managedBy?: string | null;
}

export type WorkspaceTemplateItem = ResourceItem<WorkspaceTemplateDocument>;

export interface WorkspaceTemplateItems {
  resources: WorkspaceTemplateItem[];
}

export interface TemplateRef {
  name: string;
  scope: ResourceScope;
}

/** The REST `workspace` field. `null` means no workspace; omit the field for the defaults chain. */
export type WorkspaceBinding =
  | {template: {ref: TemplateRef}}
  | {template: {inline: WorkspaceTemplateSpec}}
  | null;

/** What a create form's picker holds. `default` omits the field. */
export type WorkspaceChoice =
  | {kind: 'default'}
  | {kind: 'none'}
  | {kind: 'ref'; ref: TemplateRef; backend: WorkspaceBackend; label: string}
  | {kind: 'inline'; spec: WorkspaceTemplateSpec};

export interface ManifestApplyResult {
  apiVersion: string;
  operation: string;
  operationId: string;
  resources: {uid: string; resourceVersion: number; changed: boolean; [key: string]: unknown}[];
}

/** The `detail` of a 422 from `/api/manifests/*` (`ManifestIssue`); `path` is a JSON pointer. */
export interface ManifestErrorDetail {
  code: string;
  message: string;
  document?: number;
  path?: string;
}
