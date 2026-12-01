import {beforeEach, describe, expect, it} from 'vitest';
import {Component, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {Router, provideRouter} from '@angular/router';
import {RouterTestingHarness} from '@angular/router/testing';
import {DataService} from '../core/services/data.service';
import {WorkbenchPageComponent} from './pages/workbench.component';
import {LAST_JOB_STORAGE_KEY, rememberJob, rememberedJob, workbenchJobGuard} from './workbench-job';

@Component({standalone: true, template: 'elsewhere'})
class ElsewhereComponent {}

/** The one selection, as DataService holds it. */
class FakeData {
  private readonly job = signal<string | null>(null);
  readonly currentJobId = this.job.asReadonly();
  setCurrentJob(jobId: string | null): void {
    this.job.set(jobId);
  }
}

describe('the workbench job in the URL', () => {
  let data: FakeData;
  let router: Router;
  let harness: RouterTestingHarness;

  const url = () => router.url;

  /** Let the page's effect see a selection that was just made, and its navigation end. */
  async function settle(): Promise<void> {
    harness.detectChanges();
    await harness.fixture.whenStable();
    harness.detectChanges();
  }

  beforeEach(async () => {
    localStorage.removeItem(LAST_JOB_STORAGE_KEY);
    data = new FakeData();
    TestBed.configureTestingModule({
      providers: [
        provideRouter([
          {path: 'workbench', component: WorkbenchPageComponent, canActivate: [workbenchJobGuard]},
          {path: 'sessions', component: ElsewhereComponent},
        ]),
        {provide: DataService, useValue: data},
      ],
    });
    // The page's bar and panels are not what is tested here.
    TestBed.overrideComponent(WorkbenchPageComponent, {set: {imports: [], template: ''}});
    router = TestBed.inject(Router);
    harness = await RouterTestingHarness.create();
  });

  it('remembers and forgets the last job', () => {
    expect(rememberedJob()).toBeNull();
    rememberJob('job-a');
    expect(rememberedJob()).toBe('job-a');
    rememberJob(null);
    expect(rememberedJob()).toBeNull();
  });

  it('a link selects the job it names', async () => {
    await harness.navigateByUrl('/workbench?job=job-a');
    expect(data.currentJobId()).toBe('job-a');
    expect(url()).toBe('/workbench?job=job-a');
    await settle();
    expect(rememberedJob()).toBe('job-a');
  });

  it('a link wins over the job that is selected and the one remembered', async () => {
    data.setCurrentJob('job-b');
    rememberJob('job-c');
    await harness.navigateByUrl('/workbench?job=job-a');
    expect(data.currentJobId()).toBe('job-a');
  });

  it('opened without a job, the page goes to the job that is selected', async () => {
    // The Jobs list's "Open in Workbench" selects a job; the reader then
    // opens the workbench from the account menu, which has no job in its link.
    data.setCurrentJob('job-b');
    rememberJob('job-c');
    await harness.navigateByUrl('/workbench');
    expect(url()).toBe('/workbench?job=job-b');
    expect(data.currentJobId()).toBe('job-b');
  });

  it('opened without a job and with none selected, it goes to the job shown last', async () => {
    rememberJob('job-c');
    await harness.navigateByUrl('/workbench');
    expect(url()).toBe('/workbench?job=job-c');
    expect(data.currentJobId()).toBe('job-c');
  });

  it('opens empty when there is no job to show', async () => {
    await harness.navigateByUrl('/workbench');
    expect(url()).toBe('/workbench');
    expect(data.currentJobId()).toBeNull();
  });

  it('a selection made on the page goes into the URL and is remembered', async () => {
    await harness.navigateByUrl('/workbench?job=job-a');
    data.setCurrentJob('job-b'); // the picker
    await settle();
    expect(url()).toBe('/workbench?job=job-b');
    expect(rememberedJob()).toBe('job-b');
  });

  it('keeps the other query parameters (a Jobs panel writes its filters there)', async () => {
    await harness.navigateByUrl('/workbench?job=job-a&status=failed');
    data.setCurrentJob('job-b');
    await settle();
    expect(router.parseUrl(url()).queryParams).toEqual({job: 'job-b', status: 'failed'});
  });

  it('clearing the selection clears the URL and forgets the job', async () => {
    await harness.navigateByUrl('/workbench?job=job-a');
    await settle();
    data.setCurrentJob(null); // the picker's ×
    await settle();
    expect(url()).toBe('/workbench');
    expect(rememberedJob()).toBeNull();
    // Nothing brings the job back on the next visit.
    await harness.navigateByUrl('/sessions');
    await harness.navigateByUrl('/workbench');
    expect(url()).toBe('/workbench');
    expect(data.currentJobId()).toBeNull();
  });

  it('Back to a URL without a job selects none', async () => {
    await harness.navigateByUrl('/workbench');
    data.setCurrentJob('job-a');
    await settle();
    expect(url()).toBe('/workbench?job=job-a');
    await harness.navigateByUrl('/workbench'); // same page, as Back does
    expect(data.currentJobId()).toBeNull();
  });

  it('a selection cleared on the way to another page neither pulls the reader back nor forgets the job', async () => {
    // The Jobs list's "review queue" button clears the selection and then
    // navigates; the page is still on screen when its effect sees the null.
    await harness.navigateByUrl('/workbench?job=job-a');
    await settle();
    data.setCurrentJob(null);
    const leaving = router.navigateByUrl('/sessions');
    harness.detectChanges();
    await leaving;
    await harness.fixture.whenStable();
    expect(url()).toBe('/sessions');
    expect(rememberedJob()).toBe('job-a');
  });
});
