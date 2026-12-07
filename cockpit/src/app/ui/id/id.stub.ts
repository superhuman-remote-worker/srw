import {Component, EventEmitter, Input, Output} from '@angular/core';

/**
 * TEST-ONLY stand-in for `<app-id>`, exported under the real name so a spec can
 * `vi.mock('../../../ui/id', () => import('../../../ui/id/id.stub'))`.
 *
 * The real component declares `value = input.required()`. This project's vitest
 * pipeline drops signal-input metadata (see icon-button.stub.ts), so the binding
 * never lands and reading it throws NG0950, which kills the whole render.
 * Decorator inputs still bind, so this stub renders where the real one cannot.
 *
 * Lives in its own module because a `vi.mock` factory is hoisted above the
 * esbuild decorator helper. Not referenced by application code.
 */
@Component({
    selector: 'app-id',
    standalone: true,
    template: '<span>{{ value }}</span>',
})
export class AppIdComponent {
    @Input() value?: string | number;
    @Input() copyable?: boolean;
    @Input() link?: boolean;
    @Input() hint?: string;
    @Output() opened = new EventEmitter<string>();
}
