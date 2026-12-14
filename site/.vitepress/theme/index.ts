import DefaultTheme from 'vitepress/theme'
import { defineComponent, h } from 'vue'
import type { Theme } from 'vitepress'
import './custom.css'

// Minimal custom theme for ick.wrossmorrow.org: extends the default VitePress
// theme and registers a <CustomBlock> component for brand callouts.
const CustomBlock = defineComponent({
  name: 'CustomBlock',
  props: {
    type: { type: String, default: 'note' },
  },
  setup(props, { slots }) {
    return () =>
      h('div', { class: `ick-block ick-block-${props.type}` }, slots.default?.())
  },
})

const theme: Theme = {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('CustomBlock', CustomBlock)
  },
}

export default theme