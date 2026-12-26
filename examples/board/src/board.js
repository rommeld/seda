import {action, actions} from '/assets/datastar-1.0.5.js'

action({name:'watchBoard', apply(ctx) {
    const {el, cleanups} = ctx
    const controller = new AbortController()
    const notice = el.querySelector('#notice')
    el.classList.add('enhanced')
    el.addEventListener('change', async ({target}) => {
        const desired = target.checked
        try {
            const response = await fetch(target.form.action, {
                method: target.form.method,
                headers: {'Datastar-Request':'true'},
                body: new URLSearchParams({done: String(desired)})
            })
            if (!response.ok) throw new Error()
            notice.textContent = ''
        } catch {
            target.checked = target.defaultChecked
            notice.textContent = 'Update failed. Reload to check the latest state.'
        }
    }, {signal: controller.signal})
    cleanups.set('board', () => controller.abort())
    actions.get(ctx, el.dataset.liveUrl, {
        requestCancellation: controller, filterSignals: {include:/^$/},
        openWhenHidden:true, retry:'always', retryInterval:250
    }).catch(() => {
        el.classList.remove('enhanced')
        controller.abort()
        notice.textContent = 'Disconnected. Use Save or reload to reconnect.'
    })
}})
